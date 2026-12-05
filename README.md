# Сервер комнат для онлайн-батла

1. `npm install`
2. `npm start` (порт берётся из переменной PORT, по умолчанию 8080)
3. Разместите на хостинге с HTTPS (Render, Railway, Fly.io, VPS с nginx). Игра на HTTPS работает только с wss://, поэтому нужен TLS.
4. В игре укажите адрес сервера (см. `BT_NTFY` в файле игры):
   `window.MB_BATTLE_SERVER = 'https://ваш-сервер.example.com';`
