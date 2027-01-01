# Руководство по развёртыванию

Пошаговая инструкция по запуску `selfhosted_ecosystem` на Linux-сервере (Arch Linux / Ubuntu / Debian).

## 1. Системные требования
- Linux 24/7 (минимум 2 ядра, 4–8 ГБ ОЗУ, 10+ ГБ свободного места на SSD).
- **Python 3.11+** и пакетный менеджер **[uv](https://docs.astral.sh/uv/)** (`/usr/bin/uv`) — все зависимости скриптов описаны в PEP 723 заголовках и устанавливаются автоматически в кэш `uv`.
- **Caddy** — для автоматического HTTPS (Let's Encrypt) и reverse proxy.
- **Docker + Docker Compose** — только для локального контейнера SearXNG (опционально, но настоятельно рекомендуется для фактчека радаров).
- **Git + GitHub CLI (`gh`)** — если нужна двусторонняя синхронизация с Obsidian-хранилищами.
- **Node.js** — опционально, только для проверки синтаксиса JS при кастомизации (`node --check`).

## 2. Подготовка файлов и домена

```bash
git clone https://github.com/YOUR_USER/selfhosted_ecosystem.git
cd selfhosted_ecosystem

# Автоматически прописываем ваш домен вместо example.com
python3 scripts/setup_domain.py yourdomain.com

mkdir -p ~/digest ~/.config/digest ~/.config/systemd/user
cp -r app/* ~/digest/
cp config/llm_cascade.example.json ~/digest/llm_cascade.json
cp config/radar_profile.example.json ~/digest/radar_profile.json
cp config/sources.example.yaml ~/digest/sources.yaml
cp config/secrets.env.example ~/.config/digest/secrets.env
chmod 600 ~/.config/digest/secrets.env
```

Отредактируйте `~/.config/digest/secrets.env`: укажите хотя бы один API-ключ LLM (`GEMINI_API_KEY`, `OPENROUTER_API_KEY` или `ZAI_API_KEY`), `DIGEST_HOME`, `PORTAL_DOMAIN` и опциональные интеграции.

## 3. Авторизация и 2FA (TOTP)

Порталы `plan`, `articles`, `culture` (через единый вход `portal_auth.py`) и `dm` используют учётные данные из `~/.config/digest/grades_auth.json`:

```bash
uv run --script ~/digest/grades_web.py init-auth
chmod 600 ~/.config/digest/grades_auth.json
```

Команда задаст логин, scrypt-пароль и сгенерирует TOTP-секрет (отсканируйте QR-код в приложении-аутентификаторе).

## 4. Локальный SearXNG (Docker)

```bash
mkdir -p ~/searxng
cp config/searxng/docker-compose.yml ~/searxng/
cp config/searxng/settings.example.yml ~/searxng/settings.yml
# Замените secret_key случайной строкой:
python3 -c 'import secrets, pathlib; p=pathlib.Path.home()/"searxng/settings.yml"; p.write_text(p.read_text().replace("CHANGE_ME_TO_64_CHAR_RANDOM_HEX", secrets.token_hex(32)))'
cd ~/searxng && docker compose up -d
# Проверка:
curl -s "http://127.0.0.1:8097/search?q=test&format=json" | head -c 200
```

## 5. Опциональные интеграции

### Google Calendar (Service Account)
1. В Google Cloud Console включите **Google Calendar API** и создайте Service Account + JSON-ключ.
2. Сохраните ключ в `~/.config/digest/google_calendar.json` (`chmod 600`).
3. В настройках вашего Google Calendar откройте доступ на редактирование для email сервисного аккаунта (`...@...iam.gserviceaccount.com`).
4. Укажите `GOOGLE_CALENDAR_ID` и `GOOGLE_CALENDAR_KEY_FILE` в `secrets.env`.

### Хранилища Obsidian (Git)
1. Авторизуйте GitHub CLI: `gh auth login --insecure-storage && gh auth setup-git` (`chmod 600 ~/.config/gh/hosts.yml`).
2. Клонируйте ваши репозитории в `~/vault-git` (личный/YouTube/задачи) и `~/vault_science` (наука/ведомости) и укажите пути в `secrets.env`.

## 6. Запуск `systemd --user` и Caddy

```bash
cp systemd/*.service systemd/*.timer ~/.config/systemd/user/
systemctl --user daemon-reload

# 4 веб-портала (обязательно)
systemctl --user enable --now plan-web.service grades-web.service papers-web.service culture-web.service

# Бот Дайана и фоновые таймеры (по необходимости)
systemctl --user enable --now obsidian-bot.service
systemctl --user enable --now digest@morning.timer digest@midday.timer digest@evening.timer digest-hunter.timer digest-night-cards.timer db-maintenance.timer watchdog.timer

# Разрешаем работу user-сервисов без активной SSH-сессии
sudo loginctl enable-linger "$USER"

# Проверка статуса
systemctl --user is-active plan-web.service grades-web.service papers-web.service culture-web.service obsidian-bot.service
```

Скопируйте `config/Caddyfile.example` в `/etc/caddy/Caddyfile` (направив A-записи DNS `plan`, `dm`, `articles`, `culture` на IP сервера) и перезагрузите Caddy:

```bash
sudo systemctl reload caddy
```

## 7. Полезные команды эксплуатации и подводные камни

- **Логи сервисов:** `journalctl --user -u plan-web.service -n 50 --no-pager`
- **Состояние очереди дайджеста:** `uv run --script ~/digest/digest.py queue`
- **Статус квот LLM:** `uv run --script ~/digest/llm_router.py status`
- **Ручной тест ИИ-радара (без записи в БД):** `RADAR_FAST_TEST=1 uv run --script ~/digest/digest.py radar-test`
- **Очистка кэша `uv`:** работающие 24/7 `uv run --script` сервисы держат lock на `~/.cache/uv` — не запускайте `uv cache prune` при активных сервисах (остановите 5 юнитов → выполните `uv cache prune` → запустите обратно).
- **Бэкапы:** достаточно регулярно копировать `~/digest/seen.db`, `~/digest/grades.db` и зашифрованный архив `~/.config/digest/`.
