#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml"]
# ///
import argparse, datetime as dt, json, os, pathlib, re, sqlite3, subprocess, sys, time, zoneinfo
import yaml

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
SOURCES_FILE = HOME / "sources.yaml"
UPLOADS_DIR = HOME / "uploads"
OUT_DIR = HOME / "out"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))


def _norm_str(s: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())


def _parse_date_ymd(s: str):
    txt = (s or "").strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", txt)
    if m:
        try:
            return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None
    if re.fullmatch(r"(19|20)\d{2}", txt):
        return dt.date(int(txt), 12, 31)
    return None


def _load_source_windows() -> dict:
    windows = {}
    if SOURCES_FILE.exists():
        try:
            cfg = yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8")) or {}
            for sec in (cfg.get("sections") or []):
                sid = (sec.get("id") or "").strip()
                if sid:
                    windows[sid] = {
                        "type": sec.get("type") or "rss",
                        "window_days": max(1, int(sec.get("window_days") or 7)),
                    }
        except Exception:
            pass
    return windows


def _ensure_tables(con: sqlite3.Connection):
    con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
    con.execute("""CREATE TABLE IF NOT EXISTS culture_rejected_tombstones (
        norm_title TEXT NOT NULL,
        media_type TEXT NOT NULL DEFAULT 'movie',
        orig_title TEXT DEFAULT '',
        rejected_at TEXT NOT NULL,
        PRIMARY KEY (norm_title, media_type)
    )""")


def _table_exists(con: sqlite3.Connection, name: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone())


def run_maintenance(
    dry_run: bool = False,
    force_vacuum: bool = False,
    force_uv_prune: bool = False,
    only_if_due: bool = False,
    allow_weekly_fallback: bool = True,
) -> dict:
    today = dt.datetime.now(TZ_MSK).date()
    today_str = today.isoformat()
    now_ts = int(time.time())
    windows = _load_source_windows()

    rss_windows = [v["window_days"] for v in windows.values() if v["type"] == "rss"]
    max_rss_win = max(rss_windows) if rss_windows else 30
    cinema_win = (windows.get("cinema") or {}).get("window_days", 10)
    music_win = (windows.get("music") or {}).get("window_days", 10)
    arxiv_win = (windows.get("arxiv") or {}).get("window_days", 365)

    culture_news_days = max(21, max(cinema_win, music_win) + 11)
    culture_other_days = 60
    arxiv_rej_days = max(380, arxiv_win + 15)
    author_rej_days = 135
    citation_rej_days = 60
    manual_paper_rej_days = 90
    seen_rss_days = max(90, max_rss_win * 3)
    seen_arxiv_days = max(400, arxiv_win + 35)
    out_keep_days = 180

    size_before_mb = round((DB_PATH.stat().st_size if DB_PATH.exists() else 0) / 1048576.0, 2)
    res = {
        "ran": False,
        "dry_run": dry_run,
        "date": today_str,
        "db_before_mb": size_before_mb,
        "db_after_mb": size_before_mb,
        "deleted": {},
        "tombstones_added": 0,
        "orphan_uploads_deleted": 0,
        "old_out_files_deleted": 0,
        "vacuumed": False,
        "uv_pruned": False,
        "warnings": [],
    }

    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA journal_mode=WAL;")
        _ensure_tables(con)

        if only_if_due and not dry_run:
            row_d = con.execute("SELECT v FROM state WHERE k='last_db_maintenance_date'").fetchone()
            if row_d and row_d["v"] == today_str:
                return res

        res["ran"] = True

        # 1. pool: уже просмотренные (>3 дн.) + вышедшие за окно своей рубрики (+3 дн.)
        pool_del_seen = 0
        pool_del_old = 0
        if _table_exists(con, "pool"):
            seen_cut_ts = now_ts - 3 * 86400
            if _table_exists(con, "seen"):
                if dry_run:
                    pool_del_seen = con.execute(
                        "SELECT count(*) FROM pool WHERE fetched_ts < ? AND uid IN (SELECT uid FROM seen)",
                        (seen_cut_ts,),
                    ).fetchone()[0]
                else:
                    pool_del_seen = con.execute(
                        "DELETE FROM pool WHERE fetched_ts < ? AND uid IN (SELECT uid FROM seen)",
                        (seen_cut_ts,),
                    ).rowcount

            sec_rows = [r[0] for r in con.execute("SELECT DISTINCT section FROM pool").fetchall()]
            for sec_id in sec_rows:
                w = (windows.get(sec_id) or {}).get("window_days", 14)
                eff_days = min(w, 42) + 3
                cut_ts = now_ts - eff_days * 86400
                if dry_run:
                    pool_del_old += con.execute(
                        "SELECT count(*) FROM pool WHERE section=? AND pub_ts < ? AND NOT (fetched_ts < ? AND uid IN (SELECT uid FROM seen))",
                        (sec_id, cut_ts, seen_cut_ts),
                    ).fetchone()[0]
                else:
                    pool_del_old += con.execute(
                        "DELETE FROM pool WHERE section=? AND pub_ts < ?",
                        (sec_id, cut_ts),
                    ).rowcount
        res["deleted"]["pool_seen"] = int(pool_del_seen)
        res["deleted"]["pool_expired"] = int(pool_del_old)

        # 2. culture_queue (status='rejected') + лёгкие tombstones для ИИ-рекомендаций
        cult_del_news = 0
        cult_del_other = 0
        tomb_added = 0
        if _table_exists(con, "culture_queue"):
            cut_news = (today - dt.timedelta(days=culture_news_days)).isoformat()
            cut_other = (today - dt.timedelta(days=culture_other_days)).isoformat()
            rej_rows = con.execute(
                "SELECT id, media_type, title, orig_title, enriched, updated_at, created_at FROM culture_queue WHERE status='rejected'"
            ).fetchall()
            to_del_ids = []
            tomb_pairs = []
            for r in rej_rows:
                cid = r["id"] or ""
                eff_dt = (r["updated_at"] or r["created_at"] or today_str)[:10]
                is_news = cid.startswith(("ev:", "dig:"))
                if is_news:
                    if eff_dt >= cut_news:
                        continue
                    cult_del_news += 1
                    save_tomb = bool(int(r["enriched"] or 0))
                else:
                    if eff_dt >= cut_other:
                        continue
                    cult_del_other += 1
                    save_tomb = True
                to_del_ids.append((cid,))
                if save_tomb:
                    mt = (r["media_type"] or "movie").strip() or "movie"
                    for raw_t in (r["title"] or "", r["orig_title"] or ""):
                        nt = _norm_str(raw_t)
                        if len(nt) >= 4:
                            tomb_pairs.append((nt, mt, raw_t.strip()[:120], eff_dt))

            tomb_added = len({(x[0], x[1]) for x in tomb_pairs})
            if not dry_run:
                if tomb_pairs:
                    con.executemany(
                        "INSERT OR REPLACE INTO culture_rejected_tombstones (norm_title, media_type, orig_title, rejected_at) VALUES (?, ?, ?, ?)",
                        tomb_pairs,
                    )
                if to_del_ids:
                    con.executemany("DELETE FROM culture_queue WHERE id=?", to_del_ids)
                con.execute("DELETE FROM culture_rejected_tombstones WHERE rejected_at < ?", ((today - dt.timedelta(days=365)).isoformat(),))
        res["deleted"]["culture_rejected_news"] = int(cult_del_news)
        res["deleted"]["culture_rejected_other"] = int(cult_del_other)
        res["tombstones_added"] = int(tomb_added)

        # 3. papers_queue (status='rejected') + осиротевшие локальные PDF из uploads/
        papers_del = 0
        orphan_pdfs = 0
        if _table_exists(con, "papers_queue"):
            p_rows = con.execute(
                "SELECT id, source_tag, pub_date, pdf_url, updated_at, created_at FROM papers_queue WHERE status='rejected'"
            ).fetchall()
            del_pids = []
            seen_keep = []
            cand_files = []
            for r in p_rows:
                pid = r["id"]
                stag = (r["source_tag"] or "topic").strip().lower()
                pub_d = _parse_date_ymd(r["pub_date"] or "")
                upd_d = _parse_date_ymd(r["updated_at"] or "") or _parse_date_ymd(r["created_at"] or "")
                if stag == "topic":
                    ref_d = pub_d or upd_d
                    expired = bool(ref_d and (today - ref_d).days >= arxiv_rej_days)
                elif stag == "author":
                    ref_d = pub_d or upd_d
                    expired = bool(ref_d and (today - ref_d).days >= author_rej_days)
                elif stag == "citation":
                    ref_d = upd_d or pub_d
                    expired = bool(ref_d and (today - ref_d).days >= citation_rej_days)
                    if expired:
                        seen_keep.append((pid, (r["updated_at"] or today_str)[:10]))
                else:
                    ref_d = upd_d or pub_d
                    expired = bool(ref_d and (today - ref_d).days >= manual_paper_rej_days)

                if expired:
                    del_pids.append((pid,))
                    p_url = (r["pdf_url"] or "").strip()
                    if p_url and not p_url.startswith("http"):
                        cand_files.append(pathlib.Path(p_url))

            papers_del = len(del_pids)
            if not dry_run and del_pids:
                if seen_keep and _table_exists(con, "seen"):
                    con.executemany("INSERT OR IGNORE INTO seen VALUES (?, ?)", seen_keep)
                con.executemany("DELETE FROM papers_queue WHERE id=?", del_pids)

            if cand_files and UPLOADS_DIR.is_dir():
                u_root = UPLOADS_DIR.resolve()
                still_used = {
                    str(pathlib.Path(r[0]).resolve())
                    for r in con.execute("SELECT pdf_url FROM papers_queue WHERE pdf_url != '' AND pdf_url NOT LIKE 'http%'").fetchall()
                    if r[0]
                }
                for fp in cand_files:
                    try:
                        rp = fp.resolve()
                        if str(rp).startswith(str(u_root)) and rp.is_file() and str(rp) not in still_used:
                            orphan_pdfs += 1
                            if not dry_run:
                                rp.unlink()
                    except Exception:
                        pass
        res["deleted"]["papers_rejected"] = int(papers_del)
        res["orphan_uploads_deleted"] = int(orphan_pdfs)

        # 4. waiting_radar_log
        wrl_del = 0
        if _table_exists(con, "waiting_radar_log"):
            cut_nc = (today - dt.timedelta(days=14)).isoformat()
            cut_ev = (today - dt.timedelta(days=90)).isoformat()
            if dry_run:
                wrl_del = con.execute(
                    "SELECT count(*) FROM waiting_radar_log WHERE (event_type='no_change' AND check_date < ?) OR (event_type!='no_change' AND check_date < ?)",
                    (cut_nc, cut_ev),
                ).fetchone()[0]
            else:
                wrl_del = con.execute(
                    "DELETE FROM waiting_radar_log WHERE (event_type='no_change' AND check_date < ?) OR (event_type!='no_change' AND check_date < ?)",
                    (cut_nc, cut_ev),
                ).rowcount
        res["deleted"]["waiting_radar_log"] = int(wrl_del)

        # 5. seen (RSS/TG > 90д, arXiv > 400д; oa/s2 не трогаем)
        seen_del = 0
        if _table_exists(con, "seen"):
            cut_s_rss = (today - dt.timedelta(days=seen_rss_days)).isoformat()
            cut_s_ax = (today - dt.timedelta(days=seen_arxiv_days)).isoformat()
            sql_where = (
                "(uid NOT LIKE 'arxiv:%' AND uid NOT LIKE 'oa:%' AND uid NOT LIKE 's2:%' AND sent_date < ?) "
                "OR (uid LIKE 'arxiv:%' AND sent_date < ?)"
            )
            if dry_run:
                seen_del = con.execute(f"SELECT count(*) FROM seen WHERE {sql_where}", (cut_s_rss, cut_s_ax)).fetchone()[0]
            else:
                seen_del = con.execute(f"DELETE FROM seen WHERE {sql_where}", (cut_s_rss, cut_s_ax)).rowcount
        res["deleted"]["seen"] = int(seen_del)

        # 6. batch_cache (>14д), calendar_cache (>7д), gcal_id_map (>50 при пустой очереди), item_schedules (standalone >60д)
        if _table_exists(con, "batch_cache"):
            cut_bc = (today - dt.timedelta(days=3)).isoformat()
            if dry_run:
                res["deleted"]["batch_cache"] = int(con.execute("SELECT count(*) FROM batch_cache WHERE created_date < ?", (cut_bc,)).fetchone()[0])
            else:
                res["deleted"]["batch_cache"] = int(con.execute("DELETE FROM batch_cache WHERE created_date < ?", (cut_bc,)).rowcount)

        if _table_exists(con, "calendar_cache"):
            cut_cc = now_ts - 7 * 86400
            if dry_run:
                res["deleted"]["calendar_cache"] = int(con.execute("SELECT count(*) FROM calendar_cache WHERE fetched_ts < ?", (cut_cc,)).fetchone()[0])
            else:
                res["deleted"]["calendar_cache"] = int(con.execute("DELETE FROM calendar_cache WHERE fetched_ts < ?", (cut_cc,)).rowcount)

        if _table_exists(con, "gcal_id_map") and _table_exists(con, "gcal_sync_queue"):
            q_cnt = con.execute("SELECT count(*) FROM gcal_sync_queue").fetchone()[0]
            if q_cnt == 0:
                if dry_run:
                    tot_m = con.execute("SELECT count(*) FROM gcal_id_map").fetchone()[0]
                    res["deleted"]["gcal_id_map"] = max(0, tot_m - 50)
                else:
                    res["deleted"]["gcal_id_map"] = int(con.execute(
                        "DELETE FROM gcal_id_map WHERE rowid NOT IN (SELECT rowid FROM gcal_id_map ORDER BY rowid DESC LIMIT 50)"
                    ).rowcount)

        if _table_exists(con, "item_schedules"):
            cut_is = (today - dt.timedelta(days=60)).isoformat()
            w_is = "item_type='standalone' AND COALESCE(is_deadline, 0)=0 AND substr(start_iso, 1, 10) < ?"
            if dry_run:
                res["deleted"]["item_schedules"] = int(con.execute(f"SELECT count(*) FROM item_schedules WHERE {w_is}", (cut_is,)).fetchone()[0])
            else:
                res["deleted"]["item_schedules"] = int(con.execute(f"DELETE FROM item_schedules WHERE {w_is}", (cut_is,)).rowcount)

        # 7. Архивные ~/digest/out/*.md (>180 дней)
        old_out = 0
        if OUT_DIR.is_dir():
            cut_out_d = today - dt.timedelta(days=out_keep_days)
            for p in OUT_DIR.glob("*.md"):
                fd = _parse_date_ymd(p.name[:10])
                if fd and fd < cut_out_d:
                    old_out += 1
                    if not dry_run:
                        try:
                            p.unlink()
                        except Exception:
                            pass
        res["old_out_files_deleted"] = old_out

        if not dry_run:
            con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('last_db_maintenance_date', ?)", (today_str,))
            con.commit()

            # Ежедневный WAL checkpoint + PRAGMA optimize
            try:
                con.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                con.execute("PRAGMA optimize;")
            except Exception as e:
                res["warnings"].append(f"checkpoint/optimize: {e}")

            # Раз в 7 дней (или по --vacuum): VACUUM + uv cache prune
            row_v = con.execute("SELECT v FROM state WHERE k='last_vacuum_date'").fetchone()
            last_v_d = _parse_date_ymd(row_v["v"]) if (row_v and row_v["v"]) else None
            need_weekly = force_vacuum or (allow_weekly_fallback and ((last_v_d is None) or ((today - last_v_d).days >= 7)))

            if need_weekly:
                try:
                    con.isolation_level = None
                    con.execute("VACUUM;")
                    con.isolation_level = ""
                    con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('last_vacuum_date', ?)", (today_str,))
                    con.commit()
                    con.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                    res["vacuumed"] = True
                except Exception as e:
                    res["warnings"].append(f"VACUUM: {e}")

            if force_uv_prune:
                try:
                    r_uv = subprocess.run(["/usr/bin/uv", "cache", "prune"], capture_output=True, text=True, timeout=180)
                    if r_uv.returncode == 0:
                        res["uv_pruned"] = True
                    else:
                        res["warnings"].append(f"uv cache prune: {(r_uv.stderr or r_uv.stdout).strip()[:120]}")
                except Exception as e:
                    res["warnings"].append(f"uv cache prune: {e}")
    finally:
        con.close()

    res["db_after_mb"] = round((DB_PATH.stat().st_size if DB_PATH.exists() else 0) / 1048576.0, 2)
    return res


def format_summary_line(res: dict) -> str:
    d = res.get("deleted") or {}
    parts = []
    p_tot = int(d.get("pool_seen", 0)) + int(d.get("pool_expired", 0))
    if p_tot:
        parts.append(f"pool -{p_tot}")
    c_tot = int(d.get("culture_rejected_news", 0)) + int(d.get("culture_rejected_other", 0))
    if c_tot:
        parts.append(f"culture(скрыто) -{c_tot}")
    if d.get("papers_rejected"):
        parts.append(f"papers(скрыто) -{d['papers_rejected']}")
    if d.get("waiting_radar_log"):
        parts.append(f"radar_log -{d['waiting_radar_log']}")
    if d.get("seen"):
        parts.append(f"seen -{d['seen']}")
    if d.get("batch_cache"):
        parts.append(f"batch_cache -{d['batch_cache']}")
    if d.get("calendar_cache"):
        parts.append(f"cal_cache -{d['calendar_cache']}")
    if d.get("item_schedules"):
        parts.append(f"schedules -{d['item_schedules']}")
    if res.get("old_out_files_deleted"):
        parts.append(f"out/*.md -{res['old_out_files_deleted']}")
    if res.get("vacuumed"):
        parts.append(f"VACUUM ({res['db_before_mb']}→{res['db_after_mb']} МБ)")
    if res.get("uv_pruned"):
        parts.append("uv cache pruned")
    return ", ".join(parts) if parts else f"без изменений (seen.db: {res['db_after_mb']} МБ)"


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Обслуживание и автоочистка БД Сервера B")
    ap.add_argument("--dry-run", action="store_true", help="Показать, что будет удалено, без изменений")
    ap.add_argument("--vacuum", action="store_true", help="Принудительно выполнить VACUUM")
    ap.add_argument("--auto-vacuum", action="store_true", help="Делать VACUUM только если сегодня выбранный день недели (из настроек)")
    ap.add_argument("--uv-prune", action="store_true", help="Принудительно выполнить uv cache prune")
    args = ap.parse_args()
    do_vac = args.vacuum
    if args.auto_vacuum and not do_vac:
        try:
            import digest_control
            cfg = digest_control.load_digest_schedule()
            vday = ((cfg.get("routines") or {}).get("db_maintenance") or {}).get("vacuum_day", "Sun")
            cur_wd = digest_control.DAY_ORDER[dt.datetime.now(TZ_MSK).weekday()]
            do_vac = (cur_wd == vday)
        except Exception:
            do_vac = False
    out = run_maintenance(dry_run=args.dry_run, force_vacuum=do_vac, force_uv_prune=args.uv_prune, only_if_due=False, allow_weekly_fallback=(not args.auto_vacuum))
    print(json.dumps(out, ensure_ascii=False, indent=2))
    print("\nИтог:", format_summary_line(out))
