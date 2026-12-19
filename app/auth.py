"""Защита паролем. Включается переменной окружения APP_PASSWORD; если она не задана, вход не нужен
(удобно для локальной разработки). Сессия: подписанная HMAC cookie, ключ выводится из пароля,
поэтому сессии переживают перезапуск и сбрасываются при смене пароля."""
import hashlib
import hmac
import os
import time

COOKIE = "cs_session"
TTL = 60 * 60 * 24 * 14          # 14 дней
MAX_FAILS, LOCK_SEC = 5, 60      # 5 неверных попыток подряд -> пауза на минуту
_fails: dict[str, list] = {}     # ip -> [число ошибок, время блокировки до]


def password() -> str:
    # cmd.exe кладёт кавычки в значение (set X="abc"), пробелы по краям тоже случайны: убираем их
    return os.getenv("APP_PASSWORD", "").strip().strip("\"'").strip()


def enabled() -> bool:
    return bool(password())


def _key() -> bytes:
    return hashlib.sha256(("checkstock|" + password()).encode()).digest()


def make_token() -> str:
    exp = str(int(time.time()) + TTL)
    return exp + "." + hmac.new(_key(), exp.encode(), hashlib.sha256).hexdigest()


def valid_token(tok: str | None) -> bool:
    if not tok or "." not in tok:
        return False
    exp, sig = tok.split(".", 1)
    good = hmac.new(_key(), exp.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, good) and exp.isdigit() and int(exp) > time.time()


def locked(ip: str) -> int:
    f = _fails.get(ip)
    return max(0, int(f[1] - time.time())) if f and f[1] > time.time() else 0


def check_password(ip: str, attempt: str) -> bool:
    ok = hmac.compare_digest(hashlib.sha256(attempt.strip().encode()).digest(), hashlib.sha256(password().encode()).digest())
    if ok:
        _fails.pop(ip, None)
        return True
    f = _fails.setdefault(ip, [0, 0.0])
    f[0] += 1
    if f[0] >= MAX_FAILS:
        f[0], f[1] = 0, time.time() + LOCK_SEC
    return False
