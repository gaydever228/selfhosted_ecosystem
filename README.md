# selfhosted_ecosystem

Персональная self-hosted ИИ-экосистема для исследователя, преподавателя, разработчика и автора контента. Работает 24/7 на домашнем Linux-сервере (достаточно 2 ядер и 4–8 ГБ ОЗУ), запускается через `uv run --script` без тяжёлых фреймворков сборки и объединяет **4 веб-портала**, **умный каскад ИИ-моделей**, **дайджесты с ИИ-радаром**, **YouTube-студию с Obsidian-синком**, **систему ведомостей** и **бота-ассистента «Дайана»**.

## Архитектура и состав

| Подсистема | Поддомен (пример) | Порт | Основные модули | Документация |
| :--- | :--- | :--- | :--- | :--- |
| **План, Доска, Календарь, YouTube-студия и Настройки** | `plan.example.com` | `127.0.0.1:8094` | `plan_web.py`, `gcal_sync.py`, `tasks_sync.py`, `youtube_sync.py`, `digest_control.py` | [docs/plan.md](docs/plan.md) · [docs/youtube-studio.md](docs/youtube-studio.md) |
| **Ведомости, формулы и аналитика успеваемости** | `dm.example.com` | `127.0.0.1:8093` | `grades_web.py`, `grades_engine.py`, `grades_obsidian.py` | [docs/dm.md](docs/dm.md) |
| **Научный Радар и Очередь статей** | `articles.example.com` | `127.0.0.1:8095` | `papers_web.py` | [docs/articles.md](docs/articles.md) |
| **Кино и Музыка — Очередь, Вишлист и Оценки** | `culture.example.com` | `127.0.0.1:8096` | `culture_web.py` | [docs/culture.md](docs/culture.md) |
| **Дайджесты, Ночной охотник и ИИ-радар 2.1** | таймеры `systemd` | — | `digest.py`, `radar_profile.py`, `db_maintenance.py` | [docs/digest-and-radar.md](docs/digest-and-radar.md) |
| **ИИ-маршрутизатор, квоты и ротация VPN** | библиотека | `127.0.0.1:2080` (опц.) | `llm_router.py`, `throne_vpn.py`, `watchdog.py` | [docs/llm-router-and-vpn.md](docs/llm-router-and-vpn.md) |
| **Бот «Дайана» (Matrix ↔ Obsidian / Порталы)** | Matrix-клиент | — | `obsidian_bot.py` | [docs/bot-diana.md](docs/bot-diana.md) |
| **SSO-авторизация, шрифты и SearXNG** | `.example.com` | `127.0.0.1:8097` | `portal_auth.py`, `ui_fonts.py`, `config/searxng/` | [docs/deployment.md](docs/deployment.md) |

> Matrix-сервер и файлообменники в репозиторий не входят: `obsidian_bot.py` и доставка дайджестов подключаются к любому существующему Matrix-серверу (либо можно пользоваться командным центром на `plan.example.com` вообще без Matrix).

## Ключевые возможности

- **Единый UI и 11 тем:** 8 тёмных (Gruvbox Dark, Nord, Everforest, Miasma, Rosé Pine, Catppuccin Mocha, Tokyo Night, Kanagawa) и 3 светлых (Catppuccin Latte, Rosé Pine Dawn, Gruvbox Light), синхронизация через `localStorage`, монохромные SVG-иконки, раздельный выбор шрифтов (`ui_fonts.py`), адаптив под 27", 14", планшет 10" и телефон.
- **Безопасность:** единый вход (`portal_auth.py`, scrypt + TOTP 2FA, HMAC-кука, rate-limit по IP) для `plan`/`articles`/`culture` и изолированная сессия (преподаватель + студент) для `dm`.
- **Каскад ИИ и контроль квот:** 4 провайдера (Google AI Studio до 4 ключей, OpenRouter `:free`, OpenRouter paid `$1/д`, Z.ai без VPN), флаги `Элита`/`Резерв`, SQLite-телеметрия, графики и бэкофф при 429/503.
- **Obsidian + Git:** двусторонний синк задач (`Задачи и покупки.md`), YouTube-канбана (`videoBan.md`), сценариев и производственных файлов (`videos/`), клиппингов (`liked_news/`, `youtube_materials/`, `00-inbox/`) и ведомостей (`.base` и `.md`-карточки).
- **Автономная эксплуатация:** 7 `systemd --user` таймеров с визуальным 24-часовым редактором, ночное обслуживание SQLite (`WAL checkpoint`, `PRAGMA optimize`, `VACUUM` по расписанию) и 5-минутный `watchdog.py`.

## Структура репозитория

```text
selfhosted_ecosystem/
├── app/                     # 19 Python-модулей + FullCalendar + static/ (KaTeX, marked) + icons/
├── config/                  # Шаблоны: secrets.env.example, Caddyfile.example, sources/cascade/radar, SearXNG
├── docs/                    # Подробные README по каждой подсистеме (9 файлов)
├── scripts/
│   ├── setup_domain.py      # Автозамена example.com на ваш домен
│   └── audit_secrets.py     # Security-аудит перед коммитом
├── systemd/                 # Юниты systemd --user (5 демонов + 7 таймеров)
├── .gitignore
├── LICENSE                  # MIT
└── README.md
```

## Быстрый старт

Полная инструкция по развёртыванию — в **[docs/deployment.md](docs/deployment.md)**.

```bash
git clone https://github.com/YOUR_USER/selfhosted_ecosystem.git
cd selfhosted_ecosystem
python3 scripts/setup_domain.py yourdomain.com

mkdir -p ~/digest ~/.config/digest ~/.config/systemd/user
cp -r app/* ~/digest/
cp config/llm_cascade.example.json ~/digest/llm_cascade.json
cp config/radar_profile.example.json ~/digest/radar_profile.json
cp config/sources.example.yaml ~/digest/sources.yaml
cp config/secrets.env.example ~/.config/digest/secrets.env
chmod 600 ~/.config/digest/secrets.env

# Инициализация пароля и 2FA (TOTP)
uv run --script ~/digest/grades_web.py init-auth

# Установка и запуск systemd --user юнитов
cp systemd/*.service systemd/*.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now plan-web.service grades-web.service papers-web.service culture-web.service
loginctl enable-linger "$USER"
```

## Документация по подсистемам

1. [План, Доска, Календарь и Настройки (`plan`)](docs/plan.md)
2. [YouTube-студия (`plan` → YouTube)](docs/youtube-studio.md)
3. [Ведомости и аналитика успеваемости (`dm`)](docs/dm.md)
4. [Научный Радар и Очередь статей (`articles`)](docs/articles.md)
5. [Кино и Музыка (`culture`)](docs/culture.md)
6. [Дайджесты, Ночной охотник и ИИ-радар 2.1](docs/digest-and-radar.md)
7. [ИИ-маршрутизатор (`llm_router`) и Throne VPN](docs/llm-router-and-vpn.md)
8. [Бот-ассистент «Дайана» (`obsidian_bot`)](docs/bot-diana.md)
9. [Руководство по развёртыванию](docs/deployment.md)

## Лицензия

[MIT](LICENSE)
