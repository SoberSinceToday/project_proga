"""Website and Telegram bot sharing a single business profile."""

import json
import os
import re
import threading
import time
import urllib.request
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).parent
profile = json.loads((ROOT / "profile.json").read_text(encoding="utf8"))


def reply(message):
    """Handle the same Telegram message object in polling and local tests."""
    command = message.get("text", "").strip().lower().split("@")[0]
    if command in ("/start", "начать"):
        return f"Добро пожаловать в «{profile['name']}»! {profile['offer']}\n/price — услуги и цены\n/contact — заказ"
    if command in ("/price", "цены"):
        return profile["offer"]
    if command in ("/contact", "записаться"):
        return "Для заказа свяжитесь с нами — " + profile["contact"]
    return "Выберите /price для просмотра цен или /contact для заказа."


def poll(token):
    """Read updates using the Bot API. Keep credentials out of the image and logs."""

    def call(method, data):
        url = f"https://api.telegram.org/bot{token}/{method}"
        with urllib.request.urlopen(
            url, json.dumps(data).encode(), timeout=40
        ) as response:
            return json.load(response)["result"]

    offset = 0
    while True:
        try:
            for update in call("getUpdates", {"timeout": 25, "offset": offset}):
                message = update.get("message")
                if message and "text" in message:
                    call(
                        "sendMessage",
                        {"chat_id": message["chat"]["id"], "text": reply(message)},
                    )
                offset = update["update_id"] + 1
        except (OSError, ValueError, KeyError):
            time.sleep(5)


def render(name):
    page = (ROOT / name).read_text(encoding="utf8")
    return re.sub(
        r"\{\{(\w+)\}\}", lambda match: escape(profile[match[1]]), page
    ).encode()


class Handler(BaseHTTPRequestHandler):
    def send(self, body, mime="text/html"):
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send(b"ok", "text/plain")
        elif self.path == "/":
            self.send(render("site.html"))
        elif self.path == "/flowers.png":
            self.send((ROOT / "flowers.png").read_bytes(), "image/png")
        elif self.path == "/bot" and not os.getenv("TELEGRAM_BOT_TOKEN"):
            self.send(render("bot.html"))
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != "/bot" or os.getenv("TELEGRAM_BOT_TOKEN"):
            return self.send_error(404)
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 8192:
                raise ValueError
            message = json.loads(self.rfile.read(length))["message"]
            if not isinstance(message["text"], str):
                raise TypeError
        except (ValueError, KeyError, TypeError):
            return self.send_error(400)
        self.send(json.dumps({"text": reply(message)}).encode(), "application/json")


if __name__ == "__main__":
    if token := os.getenv("TELEGRAM_BOT_TOKEN"):
        threading.Thread(target=poll, args=(token,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
