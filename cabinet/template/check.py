"""Offline acceptance checks run in the project image."""

from html import escape

from app import profile, render, reply  # type: ignore[import-not-found]

assert escape(profile["name"]).encode() in render("site.html")
assert escape(profile["offer"]).encode() in render("site.html")
assert escape(profile["contact"]).encode() in render("site.html")
assert profile["contact"] in reply({"text": "/contact"})
assert profile["offer"] in reply({"text": "/price"})
assert profile["name"] in reply({"text": "/start"})
