<p align="center">
  <picture>
    <source media="(max-width: 576px)" srcset="docs/readme/compact.svg">
    <img src="docs/readme/cover.svg" width="100%" alt="NFT Gift Tracker — Новые лоты подарков">
  </picture>
</p>

<p align="center">
  <a href="#start"><img src="docs/readme/start-peach.svg" alt="Запуск" width="112"></a> &nbsp;
  <a href="https://github.com/rnsnwk-afk/nft-gift-tracker/archive/refs/heads/main.zip"><img src="docs/readme/zip.svg" alt="Скачать ZIP" width="147"></a>
</p>

<p align="center"><strong>Трекер новых лотов коллекционных подарков Telegram через MTProto</strong></p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/aiogram-3.x-2CA5E0?logo=telegram&logoColor=white" alt="aiogram 3">
  <img src="https://img.shields.io/badge/Telethon-26A5E4?logo=telegram&logoColor=white" alt="Telethon">
  <img src="https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white" alt="SQLite">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-View_and_Reference-lightgrey" alt="View and Reference License"></a>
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

[Портфолио severom](https://github.com/rnsnwk-afk) · [Лицензия](LICENSE)
