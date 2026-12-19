<p align="center">
  <a id="top"></a>
  <picture>
    <source media="(max-width: 576px) and (prefers-color-scheme: light)" srcset="docs/readme/compact-light.svg">
    <source media="(max-width: 576px)" srcset="docs/readme/compact.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/readme/cover-light.svg">
    <img src="docs/readme/cover.svg" alt="NFT Gift Tracker — Новые лоты подарков" width="100%">
  </picture>
</p>

<p align="center">
  <a href="#start"><img src="docs/readme/start-peach.svg" alt="Запуск" width="112"></a> &nbsp;
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/archive/refs/heads/main.zip"><img src="docs/readme/zip.svg" alt="Скачать ZIP" width="147"></a> &nbsp;
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/"><img src="docs/showcase/site.svg" alt="Обзор" width="115"></a>
</p>

<p align="center"><strong>Трекер новых лотов коллекционных подарков Telegram через MTProto</strong></p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/aiogram-3.x-2CA5E0?logo=telegram&logoColor=white" alt="aiogram 3">
  <img src="https://img.shields.io/badge/Telethon-26A5E4?logo=telegram&logoColor=white" alt="Telethon">
  <img src="https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white" alt="SQLite">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-View_and_Reference-lightgrey" alt="View and Reference License"></a>
</p>

<p align="center">
  <a href="#stats">Статистика</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/discussions">Обсуждения</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/releases">Релизы</a>
</p>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/#flow"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/demo-light.svg"><img src="docs/showcase/demo.svg" alt="Коллекция → Новый лот → Оповещение" width="100%"></picture></a>
</p>

## <a><img src="docs/readme/bell.svg" width="35" alt="" align="absmiddle"></a>О проекте

Трекер новых лотов коллекционных подарков Telegram. Получает данные через MTProto и публикует подходящие лоты от имени бота в темах супергруппы.

## <a><img src="docs/readme/star.svg" width="35" alt="" align="absmiddle"></a>Возможности

- Читает лоты через Telethon и MTProto.
- Раскладывает публикации по темам ценовых диапазонов.
- Не публикует повторные лоты и сохраняет очередь отправки в SQLite.
- Публикует только лоты продавцов с публичным `@username`: одного имени, ID или адреса кошелька недостаточно. Проверка применяется и к накопленной очереди перед отправкой. Настройки приватности продавца могут ограничивать личные сообщения.
- Число NFT продавца отображается в карточке (значения выше пяти показываются как «6+»), но не ограничивает публикацию.
- Поддерживает несколько MTProto-сессий и резервного бота.
- Даёт администратору панель управления трекером в личном чате.

## <a><img src="docs/readme/gear.svg" width="35" alt="" align="absmiddle"></a>Требования

- Python 3.10 или новее.
- API ID и API Hash приложения Telegram с [my.telegram.org](https://my.telegram.org).
- Telegram-бот от [@BotFather](https://t.me/BotFather).
- Супергруппа с включёнными темами. Добавьте бота администратором с правом управлять темами и отправлять сообщения.
- Telegram-аккаунт для авторизации MTProto.

<a id="start"></a>

## <a><img src="docs/readme/terminal.svg" width="35" alt="" align="absmiddle"></a>Установка

Склонируйте репозиторий и перейдите в каталог проекта:

```bash
git clone https://github.com/cunemu/telegram-nft-gift-tracker.git
cd telegram-nft-gift-tracker

python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env
```

Откройте файл `.env` и заполните обязательные настройки:

| Переменная | Назначение |
| --- | --- |
| `API_ID` | ID приложения с my.telegram.org |
| `API_HASH` | Hash приложения с my.telegram.org |
| `BOT_TOKEN` | Токен основного бота от @BotFather |
| `ADMIN_USER_ID` | Числовой ID администратора бота |
| `ADMIN_USERNAME` | Username администратора, с символом @ или без |
| `CHAT_ID` | ID супергруппы с темами, обычно начинается с `-100` |

### Дополнительные настройки

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `BOT2_TOKEN` | — | Токен второго бота для публикаций |
| `SEE_TG_API_TOKEN` | — | Токен see.tg API для поиска публичного владельца лота; бесплатная квота проверяется автоматически |
| `SESSION_PATH` | `tracker` | Имя или путь к основной MTProto-сессии |
| `SESSION_PATH_2` | — | Дополнительная MTProto-сессия |
| `SESSION_PATHS` | — | Другие пути сессий через запятую |
| `STARS_PER_GRAM_FALLBACK` | `150` | Резервный курс звёзд к GRAM |
| `SELLER_COOLDOWN_HOURS` | `0` | Пауза между публикациями лотов одного продавца; `0` отключает ограничение |
| `TRACKER_START_ENABLED` | `false` | Запускать сбор лотов сразу после старта |
| `ACCESS_CHAT_ID` | значение `CHAT_ID` | ID чата, в котором выдаётся доступ |
| `ACCESS_PRICE_GRAM` | `0.5` | Цена доступа в GRAM |
| `ACCESS_PRICE_STARS` | `60` | Цена доступа в звёздах |
| `ACCESS_PRICE_USDT` | `0.70` | Цена доступа в USDT |
| `ACCESS_PRICE_RUB` | `60` | Цена доступа в рублях |

Дополнительные сессии и второй бот необязательны. Значения по умолчанию уже указаны в `.env.example`.

## <a><img src="docs/readme/terminal.svg" width="35" alt="" align="absmiddle"></a>Первый запуск

1. Авторизуйте Telegram-аккаунт для MTProto:

   ```bash
   python main.py login-session
   ```

   При первом запуске введите номер телефона, код Telegram и пароль двухэтапной проверки, если он установлен. Сессия сохранится в локальный файл. Используйте отдельный аккаунт, а не основной.

2. Создайте темы с ценовыми диапазонами:

   ```bash
   python main.py setup
   ```

3. Запустите трекер:

   ```bash
   python main.py run
   ```

По умолчанию сбор лотов после запуска выключен. Администратор может включить его кнопкой в панели управления бота. Чтобы запускать сбор автоматически, задайте `TRACKER_START_ENABLED=true`.

## <a><img src="docs/readme/chat.svg" width="35" alt="" align="absmiddle"></a>Команды

| Команда | Действие |
| --- | --- |
| `python main.py login-session` | Авторизация MTProto-сессии |
| `python main.py setup` | Создание тем с ценовыми диапазонами |
| `python main.py setup-black-topic` | Создание темы для подарков с чёрным фоном |
| `python main.py setup-referral` | Создание темы для реферальных сообщений |
| `python main.py run` | Запуск бота и трекера |
| `python main.py retry-failed` | Возврат неотправленных записей в очередь |

## <a><img src="docs/readme/folder.svg" width="35" alt="" align="absmiddle"></a>Локальные данные

Во время работы программа создаёт базу `seen.db`, журналы `bot.log`, файлы с ID тем и файлы MTProto-сессий. Они содержат данные текущей установки и исключены из Git через `.gitignore`. Не добавляйте в репозиторий файл `.env` или файлы сессий.

## <a><img src="docs/readme/scroll.svg" width="35" alt="" align="absmiddle"></a>Лицензия

`LICENSE` разрешает просматривать и изучать проект для личной некоммерческой справки, а также использовать общие идеи для самостоятельной реализации. Она не разрешает копировать или изменять код, включать его в свои проекты, распространять или использовать коммерчески без письменного согласия автора. Это пользовательская ограничительная лицензия, а не стандартная open-source лицензия.

Учти: по [условиям GitHub](https://docs.github.com/en/site-policy/github-terms/github-terms-of-service) публичный репозиторий можно просматривать и форкать на самой платформе. Лицензия ограничивает использование кода за пределами прав, необходимых для работы GitHub.

---

<p align="center">
  <a href="https://t.me/cunemu"><img src="docs/readme/dm-peach.svg" alt="Написать в Telegram" width="222"></a>
</p>

<p align="center">
  <img src="docs/showcase/line.svg" alt="" width="100%">
</p>

<a id="stats"></a>

<details>
<summary><strong>Статистика проекта · языки, коммиты и календарь</strong></summary>

<p align="center">
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/stargazers"><img src="https://img.shields.io/github/stars/rnsnwk-afk/nft-gift-tracker?style=flat&amp;label=%D0%B7%D0%B2%D1%91%D0%B7%D0%B4%D1%8B&amp;labelColor=202E3D&amp;color=ffad77" alt="Звёзды GitHub"></a>
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/forks"><img src="https://img.shields.io/github/forks/rnsnwk-afk/nft-gift-tracker?style=flat&amp;label=%D1%84%D0%BE%D1%80%D0%BA%D0%B8&amp;labelColor=202E3D&amp;color=ffad77" alt="Форки GitHub"></a>
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/commits/main/"><img src="https://img.shields.io/github/last-commit/rnsnwk-afk/nft-gift-tracker/main?style=flat&amp;label=%D0%BA%D0%BE%D0%BC%D0%BC%D0%B8%D1%82&amp;labelColor=202E3D&amp;color=ffad77" alt="Последнее изменение в main"></a>
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/tree/main"><img src="https://img.shields.io/github/repo-size/rnsnwk-afk/nft-gift-tracker?style=flat&amp;label=%D1%80%D0%B0%D0%B7%D0%BC%D0%B5%D1%80&amp;labelColor=202E3D&amp;color=ffad77" alt="Размер репозитория"></a>
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/releases"><img src="https://img.shields.io/github/downloads/rnsnwk-afk/nft-gift-tracker/total?style=flat&amp;label=%D0%B7%D0%B0%D0%B3%D1%80%D1%83%D0%B7%D0%BA%D0%B8&amp;labelColor=202E3D&amp;color=ffad77" alt="Загрузки вложений релизов"></a>
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/actions"><img src="https://github.com/rnsnwk-afk/nft-gift-tracker/actions/workflows/pages/pages-build-deployment/badge.svg" alt="Публикация сайта"></a>
</p>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/#stats"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/chart-light.svg"><img src="docs/showcase/chart.svg" alt="6 коммитов в main. Языки проекта — Python" width="100%"></picture></a>
</p>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/#stats"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/grid-light.svg"><img src="docs/showcase/grid.svg" alt="Календарь активности. Активных дней — 2, рекорд подряд — 1" width="100%"></picture></a>
</p>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/#stats"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/events-light.svg"><img src="docs/showcase/events.svg" alt="Коммиты за последние 30 дней — 6" width="100%"></picture></a>
</p>

<p align="center">
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/tree/main"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/terminal-light.svg"><img src="docs/showcase/terminal.svg" alt="Клонировать nft-gift-tracker через Git" width="100%"></picture></a>
</p>

Данные на 19 декабря 2026 г. Учтены коммиты в [основной ветке](https://github.com/rnsnwk-afk/nft-gift-tracker/commits/main/). Доли языков рассчитаны по объёму кода в GitHub Linguist.

<p align="center">
  <a href="https://rnsnwk-afk.github.io/nft-gift-tracker/#stats">Статистика на сайте</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/activity">Активность</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/actions">Сборки</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/releases">Релизы</a>
</p>

</details>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/rnsnwk-afk/"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/chase-light.svg"><img src="docs/showcase/chase.svg" alt="Все проекты severom" width="100%"></picture></a>
</p>

<p align="center">
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/discussions"><img src="docs/showcase/discuss.svg" alt="Обсудить" width="133"></a> &nbsp; <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/releases/tag/showcase-2026.12"><img src="docs/showcase/assets.svg" alt="Оформление" width="161"></a>
</p>

<p align="center">
  <a href="https://rnsnwk-afk.github.io/rnsnwk-afk/">Портфолио</a> · <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/releases">Релизы</a> · <a href="LICENSE">Лицензия</a> · <a href="docs/showcase/README.md">Об оформлении</a>
</p>

<p align="center">
  <a href="#top"><picture><source media="(prefers-color-scheme: light)" srcset="docs/showcase/footer-light.svg"><img src="docs/showcase/footer.svg" alt="Наверх" width="100%"></picture></a>
</p>
