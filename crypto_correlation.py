#!/usr/bin/env python3
"""
crypto_correlation.py — инструмент поиска корреляций на крипторынке.

Загружает исторические цены (Binance с фолбэком на CoinGecko, ключи не нужны),
считает корреляции логарифмических доходностей между монетами и выводит:

  * матрицу корреляций (Пирсон и/или Спирмен) с цветовой подсветкой;
  * рейтинг пар с p-значениями и 95%-доверительными интервалами;
  * иерархические кластеры монет, движущихся как один актив;
  * бету каждой монеты к базовой (во сколько раз сильнее ходит);
  * lead-lag анализ: не следует ли монета за базовой с задержкой;
  * скользящую корреляцию к базовой (спарклайны в терминале);
  * HTML-отчёт с интерактивной тепловой картой и графиками;
  * экспорт в CSV и JSON;
  * алерты по порогам корреляции (для cron или режима --watch).

Зависимости: только стандартная библиотека Python 3.8+.
Ответы API кэшируются в ~/.cache/crypto-correlation (см. --cache-ttl).

Примеры:
    python3 crypto_correlation.py
    python3 crypto_correlation.py --symbols BTC,ETH,SOL,BNB --days 365
    python3 crypto_correlation.py --method both --rolling 30 --lag 5
    python3 crypto_correlation.py --html report.html --json result.json
    python3 crypto_correlation.py --alert "ETH/BTC<0.7" --watch 3600
    python3 crypto_correlation.py --source coingecko --quote usd

Коды выхода: 0 — успех, 2 — сработал алерт (--alert без --watch).
"""

import argparse
import csv
import hashlib
import html
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

DEFAULT_SYMBOLS = ["BTC", "ETH", "BNB", "SOL", "XRP", "ADA", "DOGE", "AVAX", "DOT", "LINK"]

INTERVAL_MS = {
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
    "1w": 604_800_000,
}
DAY_MS = 86_400_000
MAX_CANDLES = 10_000

CACHE_DIR = os.path.join(os.path.expanduser("~"), ".cache", "crypto-correlation")


# ----------------------------------------------------------------------------
# Кэш ответов API
# ----------------------------------------------------------------------------

def _cache_path(*parts) -> str:
    key = hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()
    return os.path.join(CACHE_DIR, key + ".json")


def cache_get(path: str, ttl: float):
    try:
        with open(path) as f:
            entry = json.load(f)
        if time.time() - entry["ts"] <= ttl:
            return {int(k): v for k, v in entry["data"].items()}
    except (OSError, ValueError, KeyError):
        pass
    return None


def cache_put(path: str, data: dict) -> None:
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        with open(path, "w") as f:
            json.dump({"ts": time.time(), "data": data}, f)
    except OSError:
        pass  # кэш — необязательная оптимизация


# ----------------------------------------------------------------------------
# Источники данных
# ----------------------------------------------------------------------------

def _http_json(url: str, timeout: float = 20):
    req = urllib.request.Request(url, headers={"User-Agent": "crypto-correlation-tool"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


class BinanceSource:
    """Свечи Binance /api/v3/klines; пагинация снимает лимит в 1000 свечей."""

    name = "binance"
    intervals = frozenset(INTERVAL_MS)
    default_endpoints = [
        "https://api.binance.com",
        "https://api1.binance.com",
        "https://data-api.binance.vision",
    ]

    def __init__(self, api: str = None):
        self.endpoints = [api] if api else self.default_endpoints

    def fetch(self, sym: str, quote: str, interval: str, limit: int) -> dict:
        """Возвращает {bucket: close}, где bucket = open_time_ms // interval_ms."""
        step = INTERVAL_MS[interval]
        pair = f"{sym}{quote}".upper()
        out, end_time = {}, None
        remaining = limit
        while remaining > 0:
            chunk = min(1000, remaining)
            params = {"symbol": pair, "interval": interval, "limit": chunk}
            if end_time is not None:
                params["endTime"] = end_time
            data = self._request("/api/v3/klines?" + urllib.parse.urlencode(params), pair)
            if not data:
                break
            for k in data:
                out[int(k[0]) // step] = float(k[4])
            remaining -= len(data)
            end_time = int(data[0][0]) - 1
            if len(data) < chunk:
                break  # история закончилась
        return out

    def _request(self, path: str, pair: str):
        last_error = None
        for base in self.endpoints:
            try:
                return _http_json(base + path)
            except urllib.error.HTTPError as exc:
                if exc.code in (400, 404):  # неизвестный тикер — зеркала не помогут
                    raise LookupError(f"binance не знает пару {pair}") from exc
                last_error = exc
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                last_error = exc
        raise ConnectionError(f"binance недоступен: {last_error}")


class CoinGeckoSource:
    """CoinGecko /market_chart. Таймфреймы: 1d (любая глубина), 1h (до 90 дней)."""

    name = "coingecko"
    intervals = frozenset({"1d", "1h"})
    # частые монеты; остальные ищутся через /api/v3/search
    ids = {
        "BTC": "bitcoin", "ETH": "ethereum", "BNB": "binancecoin", "SOL": "solana",
        "XRP": "ripple", "ADA": "cardano", "DOGE": "dogecoin", "AVAX": "avalanche-2",
        "DOT": "polkadot", "LINK": "chainlink", "TRX": "tron", "LTC": "litecoin",
        "MATIC": "matic-network", "UNI": "uniswap", "ATOM": "cosmos", "XLM": "stellar",
        "TON": "the-open-network", "NEAR": "near", "APT": "aptos", "ARB": "arbitrum",
    }

    def __init__(self, api: str = None):
        self.base = (api or "https://api.coingecko.com").rstrip("/")

    def fetch(self, sym: str, quote: str, interval: str, limit: int) -> dict:
        step = INTERVAL_MS[interval]
        days = max(2, math.ceil(limit * step / DAY_MS))
        if interval == "1h" and days > 90:
            raise LookupError("coingecko отдаёт часовые данные максимум за 90 дней")
        coin_id = self._resolve_id(sym)
        vs = {"USDT": "usd", "USDC": "usd", "BUSD": "usd"}.get(quote.upper(), quote.lower())
        url = (f"{self.base}/api/v3/coins/{coin_id}/market_chart?"
               + urllib.parse.urlencode({"vs_currency": vs, "days": days}))
        data = self._request(url, sym)
        out = {}
        for ts, price in data.get("prices", []):
            out[int(ts) // step] = float(price)  # последняя цена в бакете
        buckets = sorted(out)[-limit:]
        return {b: out[b] for b in buckets}

    def _resolve_id(self, sym: str) -> str:
        if sym.upper() in self.ids:
            return self.ids[sym.upper()]
        data = self._request(
            f"{self.base}/api/v3/search?" + urllib.parse.urlencode({"query": sym}), sym)
        matches = [c for c in data.get("coins", [])
                   if c.get("symbol", "").upper() == sym.upper()]
        if not matches:
            raise LookupError(f"coingecko не знает монету {sym}")
        matches.sort(key=lambda c: c.get("market_cap_rank") or 10 ** 9)
        return matches[0]["id"]

    def _request(self, url: str, sym: str):
        try:
            return _http_json(url)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise LookupError(f"coingecko не знает монету {sym}") from exc
            raise ConnectionError(f"coingecko недоступен: {exc}") from exc
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise ConnectionError(f"coingecko недоступен: {exc}") from exc


def make_sources(choice: str, api: str) -> list:
    order = {"binance": [BinanceSource(api)],
             "coingecko": [CoinGeckoSource(api)],
             "auto": [BinanceSource(api), CoinGeckoSource(api)]}
    return order[choice]


def fetch_symbol(sources: list, sym: str, quote: str, interval: str,
                 limit: int, cache_ttl: float):
    """Пробует источники по очереди (fallback для каждой монеты отдельно)."""
    errors = []
    for src in sources:
        if interval not in src.intervals:
            errors.append(f"{src.name}: таймфрейм {interval} не поддерживается")
            continue
        path = _cache_path(src.name, sym, quote, interval, limit)
        if cache_ttl > 0:
            cached = cache_get(path, cache_ttl)
            if cached:
                return cached, f"{src.name} (кэш)"
        try:
            data = src.fetch(sym.upper(), quote, interval, limit)
            if len(data) >= 3:
                cache_put(path, data)
                return data, src.name
            errors.append(f"{src.name}: слишком мало данных")
        except (LookupError, ConnectionError) as exc:
            errors.append(str(exc))
    raise LookupError(f"{sym}: " + "; ".join(errors))


def load_prices(sources, symbols, quote, interval, limit, cache_ttl):
    """Загружает монеты и выравнивает по общим временным бакетам.

    Возвращает (цены {монета: [float]}, таймстемпы [ms], источники {монета: имя}).
    """
    series, used = {}, {}
    for sym in symbols:
        print(f"  загрузка {sym}...", file=sys.stderr)
        try:
            data, src = fetch_symbol(sources, sym, quote, interval, limit, cache_ttl)
            series[sym.upper()], used[sym.upper()] = data, src
        except LookupError as exc:
            print(f"  ! {exc} — пропускаю", file=sys.stderr)

    if len(series) < 2:
        raise SystemExit("Нужно минимум две монеты с доступными данными.")
    common = set.intersection(*(set(s) for s in series.values()))
    if len(common) < 3:
        raise SystemExit("Слишком мало общих точек данных между монетами.")
    buckets = sorted(common)
    step = INTERVAL_MS[interval]
    prices = {sym: [s[b] for b in buckets] for sym, s in series.items()}
    return prices, [b * step for b in buckets], used


# ----------------------------------------------------------------------------
# Математика
# ----------------------------------------------------------------------------

def log_returns(prices: list) -> list:
    return [math.log(b / a) for a, b in zip(prices, prices[1:]) if a > 0 and b > 0]


def ranks(values: list) -> list:
    """Ранги со средним для совпадающих значений (для Спирмена)."""
    order = sorted(range(len(values)), key=values.__getitem__)
    result = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg_rank = (i + j) / 2 + 1
        for k in range(i, j + 1):
            result[order[k]] = avg_rank
        i = j + 1
    return result


def _demean(x: list):
    """Центрированный ряд и его норма — общая заготовка для корреляций."""
    m = statistics.fmean(x)
    dx = [v - m for v in x]
    return dx, math.sqrt(math.fsum(d * d for d in dx))


def pearson(x: list, y: list) -> float:
    dx, nx = _demean(x)
    dy, ny = _demean(y)
    if nx == 0 or ny == 0:
        return float("nan")
    return math.fsum(a * b for a, b in zip(dx, dy)) / (nx * ny)


def spearman(x: list, y: list) -> float:
    return pearson(ranks(x), ranks(y))


def correlation_matrix(returns: dict, use_ranks: bool = False) -> dict:
    """Полная матрица за один проход: центрирование и нормы каждого ряда
    считаются один раз, пары — только скалярное произведение."""
    prep = {s: _demean(ranks(r) if use_ranks else r) for s, r in returns.items()}
    syms = list(returns)
    matrix = {}
    for i, a in enumerate(syms):
        dxa, na = prep[a]
        matrix[(a, a)] = 1.0
        for b in syms[i + 1:]:
            dxb, nb = prep[b]
            if na == 0 or nb == 0:
                c = float("nan")
            else:
                c = math.fsum(p * q for p, q in zip(dxa, dxb)) / (na * nb)
            matrix[(a, b)] = matrix[(b, a)] = c
    return matrix


def fisher_stats(r: float, n: int):
    """(p-значение, нижняя и верхняя границы 95% ДИ) через z-преобразование
    Фишера с нормальной аппроксимацией."""
    if n < 4 or math.isnan(r) or abs(r) >= 1:
        return float("nan"), float("nan"), float("nan")
    z, se = math.atanh(r), 1 / math.sqrt(n - 3)
    p = math.erfc(abs(z) / se / math.sqrt(2))
    return p, math.tanh(z - 1.96 * se), math.tanh(z + 1.96 * se)


def beta(x: list, base: list) -> float:
    """Бета монеты к базовой: cov(x, base) / var(base)."""
    dx, _ = _demean(x)
    db, nb = _demean(base)
    if nb == 0:
        return float("nan")
    return math.fsum(a * b for a, b in zip(dx, db)) / (nb * nb)


def rolling_correlation(x: list, y: list, w: int) -> list:
    """Скользящая корреляция за O(n): суммы окна обновляются инкрементально
    вместо пересчёта каждого окна с нуля (O(n*w))."""
    n = len(x)
    if w < 2 or w > n:
        return []
    sx, sy = math.fsum(x[:w]), math.fsum(y[:w])
    sxx = math.fsum(a * a for a in x[:w])
    syy = math.fsum(b * b for b in y[:w])
    sxy = math.fsum(a * b for a, b in zip(x[:w], y[:w]))
    out, i = [], w
    while True:
        vx, vy = w * sxx - sx * sx, w * syy - sy * sy
        if vx > 0 and vy > 0:
            out.append((w * sxy - sx * sy) / math.sqrt(vx * vy))
        else:
            out.append(float("nan"))
        if i >= n:
            return out
        a0, b0, a1, b1 = x[i - w], y[i - w], x[i], y[i]
        sx += a1 - a0
        sy += b1 - b0
        sxx += a1 * a1 - a0 * a0
        syy += b1 * b1 - b0 * b0
        sxy += a1 * b1 - a0 * b0
        i += 1


def lead_lag(base: list, coin: list, max_lag: int) -> dict:
    """Корреляция coin[t + lag] с base[t] для lag in [-max_lag, max_lag].

    Положительный лаг: монета повторяет движение базовой через lag свечей,
    отрицательный — опережает её."""
    out = {}
    for k in range(-max_lag, max_lag + 1):
        if k >= 0:
            xs, ys = base[:len(base) - k or None], coin[k:]
        else:
            xs, ys = base[-k:], coin[:len(coin) + k]
        out[k] = pearson(xs, ys) if len(xs) > 2 else float("nan")
    return out


def find_clusters(matrix: dict, syms: list, min_corr: float) -> list:
    """Агломеративная кластеризация (average linkage): объединяет группы,
    пока средняя межгрупповая корреляция не упадёт ниже min_corr.

    Возвращает [(члены, средняя внутренняя корреляция | None), ...]."""
    groups = [[s] for s in syms]

    def avg(g1, g2):
        vals = [matrix[(a, b)] for a in g1 for b in g2 if not math.isnan(matrix[(a, b)])]
        return statistics.fmean(vals) if vals else float("nan")

    while len(groups) > 1:
        best = None
        for i in range(len(groups)):
            for j in range(i + 1, len(groups)):
                c = avg(groups[i], groups[j])
                if not math.isnan(c) and (best is None or c > best[0]):
                    best = (c, i, j)
        if best is None or best[0] < min_corr:
            break
        _, i, j = best
        groups[i] += groups.pop(j)

    result = []
    for g in groups:
        internal = None
        if len(g) > 1:
            internal = statistics.fmean(
                matrix[(a, b)] for i, a in enumerate(g) for b in g[i + 1:])
        result.append((g, internal))
    result.sort(key=lambda item: (-len(item[0]), item[0]))
    return result


# ----------------------------------------------------------------------------
# Вывод в терминал
# ----------------------------------------------------------------------------

USE_COLOR = sys.stdout.isatty()


def colorize(value: float) -> str:
    """Число с цветом от красного (-1) через серый (0) к зелёному (+1)."""
    if value is None or math.isnan(value):
        return "   n/a"
    text = f"{value:+.2f}".rjust(6)
    if not USE_COLOR:
        return text
    if value >= 0.8:
        code = "38;5;46"
    elif value >= 0.5:
        code = "38;5;76"
    elif value >= 0.2:
        code = "38;5;108"
    elif value > -0.2:
        code = "38;5;245"
    elif value > -0.5:
        code = "38;5;173"
    else:
        code = "38;5;196"
    return f"\033[{code}m{text}\033[0m"


def fmt_p(p: float) -> str:
    if math.isnan(p):
        return "p=n/a"
    return "p<0.001" if p < 0.001 else f"p={p:.3f}"


def print_matrix(matrix: dict, syms: list, title: str) -> None:
    width = max(6, max(len(s) for s in syms) + 1)
    print(f"\n=== {title} ===")
    print(" " * width + "".join(s.rjust(7) for s in syms))
    for a in syms:
        print(a.rjust(width) + "".join(" " + colorize(matrix[(a, b)]) for b in syms))


def sorted_pairs(matrix: dict, syms: list, n_points: int) -> list:
    pairs = []
    for i, a in enumerate(syms):
        for b in syms[i + 1:]:
            r = matrix[(a, b)]
            if math.isnan(r):
                continue
            p, lo, hi = fisher_stats(r, n_points)
            pairs.append({"a": a, "b": b, "r": r, "p": p, "ci": [lo, hi]})
    pairs.sort(key=lambda x: -x["r"])
    return pairs


def print_top_pairs(pairs: list, count: int) -> None:
    if not pairs:
        return

    def line(pr):
        if math.isnan(pr["p"]):
            return f"  {pr['a']}/{pr['b']}: {colorize(pr['r'])}"
        ci = f"95% ДИ {pr['ci'][0]:+.2f}..{pr['ci'][1]:+.2f}"
        return f"  {pr['a']}/{pr['b']}: {colorize(pr['r'])}  [{ci}, {fmt_p(pr['p'])}]"

    print("\n=== Самые коррелированные пары ===")
    for pr in pairs[:count]:
        print(line(pr))
    print("\n=== Наименее коррелированные пары (кандидаты для диверсификации) ===")
    for pr in pairs[-count:]:
        print(line(pr))


def print_clusters(clusters: list) -> None:
    print("\n=== Кластеры (монеты, движущиеся как один актив) ===")
    n = 0
    for members, internal in clusters:
        if len(members) > 1:
            n += 1
            print(f"  Кластер {n} (ср. корр. {internal:+.2f}): {', '.join(members)}")
    singles = [m[0] for m, _ in clusters if len(m) == 1]
    if singles:
        print(f"  Вне кластеров: {', '.join(singles)}")


def print_beta(betas: dict, base: str) -> None:
    print(f"\n=== Бета к {base} (насколько сильнее ходит) ===")
    for sym, b in sorted(betas.items(), key=lambda kv: -kv[1]):
        bar = "#" * min(40, int(abs(b) * 20))
        print(f"  {sym.rjust(6)}  {b:+.2f}  {bar}")


def print_lead_lag(lags: dict, base: str, max_lag: int) -> None:
    print(f"\n=== Lead-lag к {base} (лаги ±{max_lag} свечей) ===")
    print("  положительный лаг: монета повторяет движение базовой с задержкой")
    for sym, table in lags.items():
        best = max(table, key=lambda k: abs(table[k]) if not math.isnan(table[k]) else -1)
        note = ""
        if best != 0 and abs(table[best]) > abs(table[0]) + 0.02:
            note = "  <- возможный сдвиг"
        print(f"  {sym.rjust(6)}  синхронно: {colorize(table[0])}   "
              f"лучший лаг {best:+d}: {colorize(table[best])}{note}")


SPARK_CHARS = "▁▂▃▄▅▆▇█"


def sparkline(values: list) -> str:
    out = []
    for v in values:  # шкала фиксирована: -1..+1, чтобы графики были сравнимы
        if math.isnan(v):
            out.append(" ")
        else:
            out.append(SPARK_CHARS[min(len(SPARK_CHARS) - 1,
                                       int((v + 1) / 2 * len(SPARK_CHARS)))])
    return "".join(out)


def print_rolling(rolling: dict, base: str, window: int, max_width: int = 60) -> None:
    print(f"\n=== Скользящая корреляция к {base} (окно {window}, шкала -1..+1) ===")
    for sym, series in rolling.items():
        if not series:
            print(f"  {sym}: недостаточно данных для окна {window}")
            continue
        print(f"  {sym.rjust(6)} {sparkline(series[-max_width:])} "
              f"сейчас: {colorize(series[-1])}")


# ----------------------------------------------------------------------------
# Экспорт: CSV / JSON
# ----------------------------------------------------------------------------

def write_csv(matrix: dict, syms: list, path: str) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([""] + syms)
        for a in syms:
            writer.writerow([a] + ["" if math.isnan(matrix[(a, b)]) else
                                   f"{matrix[(a, b)]:.4f}" for b in syms])
    print(f"CSV сохранён: {path}")


def _clean(obj):
    """NaN -> None, чтобы JSON был валидным."""
    if isinstance(obj, float):
        return None if math.isnan(obj) else round(obj, 6)
    if isinstance(obj, dict):
        return {k: _clean(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_clean(v) for v in obj]
    return obj


def write_json(ctx: dict, path: str) -> None:
    payload = _clean({
        "generated": ctx["generated"],
        "params": ctx["params"],
        "symbols": ctx["syms"],
        "points": ctx["n_points"],
        "period": ctx["period"],
        "sources": ctx["sources"],
        "matrix": {name: {a: {b: m[(a, b)] for b in ctx["syms"]} for a in ctx["syms"]}
                   for name, m in ctx["matrices"].items()},
        "pairs": ctx["pairs"],
        "clusters": [{"members": m, "avg_corr": c} for m, c in ctx["clusters"]],
        "beta": ctx["betas"],
        "lead_lag": ctx["lags"],
        "rolling": ({"base": ctx["base"], "window": ctx["params"]["rolling"],
                     "series": ctx["rolling"]} if ctx["rolling"] else None),
    })
    out = json.dumps(payload, ensure_ascii=False, indent=2)
    if path == "-":
        print(out)
    else:
        with open(path, "w") as f:
            f.write(out)
        print(f"JSON сохранён: {path}")


# ----------------------------------------------------------------------------
# HTML-отчёт
# ----------------------------------------------------------------------------

HTML_HEAD = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Корреляции крипторынка</title>
<style>
:root { color-scheme: light dark; }
body { margin: 0; font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
  background: var(--page); color: var(--ink); }
body {
  --page:#f9f9f7; --surface:#fcfcfb; --ink:#0b0b0b; --ink2:#52514e;
  --muted:#898781; --grid:#e1e0d9; --axis:#c3c2b7;
  --border:rgba(11,11,11,.10);
  --pos:#2a78d6; --neg:#e34948; --mid:#f0efec; --accent:#2a78d6;
}
@media (prefers-color-scheme: dark) { body {
  --page:#0d0d0d; --surface:#1a1a19; --ink:#ffffff; --ink2:#c3c2b7;
  --muted:#898781; --grid:#2c2c2a; --axis:#383835;
  --border:rgba(255,255,255,.10);
  --pos:#3987e5; --neg:#e66767; --mid:#383835; --accent:#3987e5;
} }
.wrap { max-width: 980px; margin: 0 auto; padding: 24px 20px 48px; }
h1 { font-size: 22px; margin: 0 0 4px; }
h2 { font-size: 15px; margin: 0 0 10px; }
.meta { color: var(--ink2); font-size: 13px; margin-bottom: 8px; }
.card { background: var(--surface); border: 1px solid var(--border);
  border-radius: 10px; padding: 16px 18px; margin: 14px 0; overflow-x: auto; }
.note { color: var(--muted); font-size: 12px; margin-top: 8px; }
table { border-collapse: collapse; font-size: 13px; }
table.matrix { border-collapse: separate; border-spacing: 2px; }
.matrix th { color: var(--muted); font-weight: 600; font-size: 12px; padding: 2px 6px; }
.matrix td.cell { min-width: 50px; text-align: center; padding: 6px 4px;
  border-radius: 4px; font-variant-numeric: tabular-nums; cursor: default; }
td.cell { background: color-mix(in oklab, var(--pos) var(--mix), var(--mid)); }
td.cell.neg { background: color-mix(in oklab, var(--neg) var(--mix), var(--mid)); }
td.cell.strong { color: #fff; }
.scale { display: flex; align-items: center; gap: 8px; margin-top: 10px;
  color: var(--muted); font-size: 12px; }
.scale .ramp { width: 180px; height: 10px; border-radius: 4px;
  background: linear-gradient(to right, var(--neg), var(--mid), var(--pos)); }
table.plain th { text-align: left; color: var(--muted); font-weight: 600;
  padding: 4px 14px 4px 0; border-bottom: 1px solid var(--grid); }
table.plain td { padding: 5px 14px 5px 0; border-bottom: 1px solid var(--grid);
  font-variant-numeric: tabular-nums; }
.chip { display: inline-block; padding: 3px 9px; margin: 2px 4px 2px 0;
  border: 1px solid var(--border); border-radius: 999px; font-size: 12px; }
.cluster-row { margin: 6px 0; }
.bar-row { display: flex; align-items: center; gap: 10px; margin: 7px 0;
  font-size: 13px; font-variant-numeric: tabular-nums; }
.bar-row .lbl { width: 52px; color: var(--ink2); text-align: right; }
.bar-row .track { flex: 1; max-width: 420px; }
.bar-row .bar { height: 10px; border-radius: 4px; background: var(--pos); }
.bar-row .bar.neg { background: var(--neg); }
.chart { margin: 14px 0 4px; }
.chart .title { font-size: 13px; color: var(--ink2); margin-bottom: 2px; }
.chart svg { display: block; width: 100%; height: auto; }
.chart .gl { stroke: var(--grid); stroke-width: 1; }
.chart .zero { stroke: var(--axis); stroke-width: 1; }
.chart .ln { stroke: var(--accent); stroke-width: 2; fill: none; }
.chart .yl { fill: var(--muted); font-size: 10px; }
.chart .last { fill: var(--ink); font-size: 11px; font-weight: 600; }
.chart .cross { stroke: var(--axis); stroke-width: 1; visibility: hidden; }
.chart .dot { fill: var(--accent); visibility: hidden; }
#tip { position: fixed; pointer-events: none; background: var(--surface);
  color: var(--ink); border: 1px solid var(--border); border-radius: 6px;
  padding: 5px 9px; font-size: 12px; box-shadow: 0 2px 8px rgba(0,0,0,.15);
  visibility: hidden; z-index: 10; white-space: nowrap; }
</style></head><body><div class="wrap">
"""

HTML_SCRIPT = """<div id="tip"></div>
<script>
(function () {
  var tip = document.getElementById('tip');
  function show(x, y, text) {
    tip.textContent = text;
    tip.style.visibility = 'visible';
    var w = tip.offsetWidth;
    tip.style.left = Math.min(x + 14, innerWidth - w - 8) + 'px';
    tip.style.top = (y + 14) + 'px';
  }
  function hide() { tip.style.visibility = 'hidden'; }
  document.querySelectorAll('[data-tip]').forEach(function (el) {
    el.addEventListener('mousemove', function (e) { show(e.clientX, e.clientY, el.dataset.tip); });
    el.addEventListener('mouseleave', hide);
  });
  document.querySelectorAll('.chart').forEach(function (ch) {
    var vals = JSON.parse(ch.dataset.values), dates = JSON.parse(ch.dataset.dates);
    var svg = ch.querySelector('svg'), cross = svg.querySelector('.cross'),
        dot = svg.querySelector('.dot');
    var x0 = 40, x1 = 630, y0 = 10, y1 = 118;
    function xAt(i) { return x0 + i * (x1 - x0) / Math.max(1, vals.length - 1); }
    function yAt(v) { return y1 - (v + 1) / 2 * (y1 - y0); }
    svg.addEventListener('mousemove', function (e) {
      var r = svg.getBoundingClientRect();
      var px = (e.clientX - r.left) * (640 / r.width);
      var i = Math.round((px - x0) / ((x1 - x0) / Math.max(1, vals.length - 1)));
      i = Math.max(0, Math.min(vals.length - 1, i));
      if (vals[i] === null) { cross.style.visibility = dot.style.visibility = 'hidden'; hide(); return; }
      cross.setAttribute('x1', xAt(i)); cross.setAttribute('x2', xAt(i));
      dot.setAttribute('cx', xAt(i)); dot.setAttribute('cy', yAt(vals[i]));
      cross.style.visibility = dot.style.visibility = 'visible';
      show(e.clientX, e.clientY, dates[i] + ': r = ' + vals[i].toFixed(2));
    });
    svg.addEventListener('mouseleave', function () {
      cross.style.visibility = dot.style.visibility = 'hidden'; hide();
    });
  });
})();
</script></div></body></html>
"""


def _cell(r: float, tip: str) -> str:
    if math.isnan(r):
        return '<td class="cell" style="--mix:0%">n/a</td>'
    classes = "cell" + (" neg" if r < 0 else "") + (" strong" if abs(r) >= 0.65 else "")
    return (f'<td class="{classes}" style="--mix:{abs(r) * 100:.0f}%" '
            f'data-tip="{html.escape(tip, quote=True)}">{r:+.2f}</td>')


def _html_matrix(matrix, syms, n_points, title):
    head = "<tr><th></th>" + "".join(f"<th>{html.escape(s)}</th>" for s in syms) + "</tr>"
    rows = []
    for a in syms:
        cells = []
        for b in syms:
            r = matrix[(a, b)]
            p, lo, hi = fisher_stats(r, n_points)
            tip = (f"{a}–{b}: r={r:+.2f}" if a != b else f"{a}: 1.00")
            if a != b and not math.isnan(p):
                tip += f", {fmt_p(p)}, 95% ДИ {lo:+.2f}…{hi:+.2f}"
            cells.append(_cell(r, tip))
        rows.append(f"<tr><th>{html.escape(a)}</th>" + "".join(cells) + "</tr>")
    return (f'<div class="card"><h2>{title}</h2>'
            f'<table class="matrix">{head}{"".join(rows)}</table>'
            '<div class="scale"><span>-1</span><div class="ramp"></div>'
            '<span>+1</span><span>корреляция доходностей</span></div></div>')


def _html_pairs(pairs, count):
    def rows(items):
        out = []
        for pr in items:
            no_stats = math.isnan(pr["p"])
            ci = "—" if no_stats else f"{pr['ci'][0]:+.2f} … {pr['ci'][1]:+.2f}"
            out.append(f"<tr><td>{pr['a']}/{pr['b']}</td><td>{pr['r']:+.2f}</td>"
                       f"<td>{ci}</td><td>{'—' if no_stats else fmt_p(pr['p'])}</td></tr>")
        return "".join(out)

    head = "<tr><th>Пара</th><th>r</th><th>95% ДИ</th><th>Значимость</th></tr>"
    return ('<div class="card"><h2>Самые коррелированные пары</h2>'
            f'<table class="plain">{head}{rows(pairs[:count])}</table>'
            '<h2 style="margin-top:16px">Наименее коррелированные (диверсификация)</h2>'
            f'<table class="plain">{head}{rows(pairs[-count:])}</table></div>')


def _html_clusters(clusters):
    rows = []
    n = 0
    for members, internal in clusters:
        if len(members) > 1:
            n += 1
            chips = "".join(f'<span class="chip">{html.escape(m)}</span>' for m in members)
            rows.append(f'<div class="cluster-row">Кластер {n} '
                        f'(ср. корр. {internal:+.2f}): {chips}</div>')
    singles = [m[0] for m, _ in clusters if len(m) == 1]
    if singles:
        chips = "".join(f'<span class="chip">{html.escape(s)}</span>' for s in singles)
        rows.append(f'<div class="cluster-row">Вне кластеров: {chips}</div>')
    return ('<div class="card"><h2>Кластеры</h2>' + "".join(rows) +
            '<div class="note">Монеты внутри кластера движутся как один актив — '
            'для диверсификации выбирайте из разных кластеров.</div></div>')


def _html_beta(betas, base):
    max_b = max((abs(b) for b in betas.values() if not math.isnan(b)), default=1) or 1
    rows = []
    for sym, b in sorted(betas.items(), key=lambda kv: -kv[1]):
        width = abs(b) / max_b * 100
        cls = "bar neg" if b < 0 else "bar"
        rows.append(f'<div class="bar-row"><span class="lbl">{html.escape(sym)}</span>'
                    f'<div class="track"><div class="{cls}" style="width:{width:.0f}%">'
                    f'</div></div><span>{b:+.2f}</span></div>')
    return (f'<div class="card"><h2>Бета к {html.escape(base)}</h2>' + "".join(rows) +
            '<div class="note">Бета &gt; 1 — монета ходит сильнее базовой, '
            '&lt; 1 — слабее, &lt; 0 — в противофазе.</div></div>')


def _html_lead_lag(lags, base, max_lag):
    rows = []
    for sym, table in lags.items():
        best = max(table, key=lambda k: abs(table[k]) if not math.isnan(table[k]) else -1)
        mark = " ←" if best != 0 and abs(table[best]) > abs(table[0]) + 0.02 else ""
        lag_txt = f"{best:+d}" if best else "0"
        rows.append(f"<tr><td>{html.escape(sym)}</td><td>{table[0]:+.2f}</td>"
                    f"<td>{lag_txt}{mark}</td><td>{table[best]:+.2f}</td></tr>")
    head = ("<tr><th>Монета</th><th>r синхронно</th>"
            "<th>Лучший лаг</th><th>r на лаге</th></tr>")
    return (f'<div class="card"><h2>Lead-lag к {html.escape(base)} (±{max_lag} свечей)</h2>'
            f'<table class="plain">{head}{"".join(rows)}</table>'
            '<div class="note">Положительный лаг: монета повторяет движение базовой '
            'с задержкой; стрелка — лаг заметно сильнее синхронной связи.</div></div>')


def _html_rolling(rolling, dates, base, window):
    x0, x1, y0, y1 = 40, 630, 10, 118

    def y_at(v):
        return y1 - (v + 1) / 2 * (y1 - y0)

    charts = []
    for sym, series in rolling.items():
        if not series:
            continue
        n = len(series)
        pts = []
        for i, v in enumerate(series):
            if not math.isnan(v):
                x = x0 + i * (x1 - x0) / max(1, n - 1)
                pts.append(f"{x:.1f},{y_at(v):.1f}")
        grid = "".join(
            f'<line class="{"zero" if lv == 0 else "gl"}" x1="{x0}" y1="{y_at(lv):.1f}" '
            f'x2="{x1}" y2="{y_at(lv):.1f}"/>'
            f'<text class="yl" x="{x0 - 6}" y="{y_at(lv) + 3:.1f}" '
            f'text-anchor="end">{f"{lv:+d}" if lv else "0"}</text>'
            for lv in (-1, 0, 1))
        last = series[-1]
        label = (f'<text class="last" x="{x1 + 4}" y="{y_at(last) + 4:.1f}">'
                 f'{last:+.2f}</text>') if not math.isnan(last) else ""
        vals_json = html.escape(json.dumps(
            [None if math.isnan(v) else round(v, 4) for v in series]), quote=True)
        dates_json = html.escape(json.dumps(dates[-n:]), quote=True)
        charts.append(
            f'<div class="chart" data-values="{vals_json}" data-dates="{dates_json}">'
            f'<div class="title">{html.escape(base)} — {html.escape(sym)}</div>'
            f'<svg viewBox="0 0 690 130">{grid}'
            f'<polyline class="ln" points="{" ".join(pts)}"/>{label}'
            f'<line class="cross" y1="{y0}" y2="{y1}"/><circle class="dot" r="3"/>'
            '</svg></div>')
    return (f'<div class="card"><h2>Скользящая корреляция к {html.escape(base)} '
            f'(окно {window})</h2>' + "".join(charts) + '</div>')


def write_html(ctx: dict, path: str) -> None:
    parts = [HTML_HEAD]
    p = ctx["params"]
    parts.append(f"<h1>Корреляции крипторынка</h1>"
                 f'<div class="meta">{", ".join(ctx["syms"])} · период {ctx["period"]} '
                 f'· таймфрейм {p["interval"]} · {ctx["n_points"]} точек доходности '
                 f'· сгенерировано {ctx["generated"]}</div>')
    for name, matrix in ctx["matrices"].items():
        title = {"pearson": "Корреляция Пирсона (лог-доходности)",
                 "spearman": "Ранговая корреляция Спирмена"}[name]
        parts.append(_html_matrix(matrix, ctx["syms"], ctx["n_points"], title))
    parts.append(_html_pairs(ctx["pairs"], p["top"]))
    parts.append(_html_clusters(ctx["clusters"]))
    parts.append(_html_beta(ctx["betas"], ctx["base"]))
    if ctx["lags"]:
        parts.append(_html_lead_lag(ctx["lags"], ctx["base"], p["lag"]))
    if ctx["rolling"]:
        parts.append(_html_rolling(ctx["rolling"], ctx["dates"], ctx["base"], p["rolling"]))
    parts.append(HTML_SCRIPT)
    with open(path, "w") as f:
        f.write("".join(parts))
    print(f"HTML-отчёт сохранён: {path}")


# ----------------------------------------------------------------------------
# Алерты
# ----------------------------------------------------------------------------

ALERT_RE = re.compile(r"^\s*(\w+)\s*/\s*(\w+)\s*([<>])\s*([-+]?\d*\.?\d+)\s*$")


def parse_alert(expr: str):
    m = ALERT_RE.match(expr)
    if not m:
        raise ValueError(f"не понимаю алерт {expr!r}; формат: BTC/ETH<0.7 или A/B>0.9")
    return m.group(1).upper(), m.group(2).upper(), m.group(3), float(m.group(4))


def check_alerts(alerts: list, matrix: dict, syms: list) -> list:
    """Возвращает сообщения по сработавшим алертам (по полнопериодному Пирсону)."""
    triggered = []
    for a, b, op, threshold in alerts:
        if a not in syms or b not in syms:
            triggered.append(f"АЛЕРТ {a}/{b}: монета не загружена")
            continue
        r = matrix[(a, b)]
        if math.isnan(r):
            continue
        if (op == "<" and r < threshold) or (op == ">" and r > threshold):
            triggered.append(f"АЛЕРТ {a}/{b}: r={r:+.3f} {op} {threshold}")
    return triggered


# ----------------------------------------------------------------------------
# Основной цикл
# ----------------------------------------------------------------------------

def run_analysis(args, sources, symbols, alerts) -> list:
    """Один цикл: загрузка, расчёты, вывод, экспорт. Возвращает алерты."""
    step = INTERVAL_MS[args.interval]
    limit = args.days * DAY_MS // step + 1
    cache_ttl = 0 if args.no_cache else args.cache_ttl

    print(f"Загрузка {len(symbols)} монет, {args.interval} x {limit} свечей...",
          file=sys.stderr)
    prices, timeline, used = load_prices(
        sources, symbols, args.quote, args.interval, limit, cache_ttl)
    syms = list(prices)
    returns = {s: log_returns(p) for s, p in prices.items()}
    n_points = min(len(r) for r in returns.values())

    date_fmt = "%Y-%m-%d" if step >= DAY_MS else "%m-%d %H:%M"

    def fmt_ts(ms):
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(date_fmt)

    period = f"{fmt_ts(timeline[0])} — {fmt_ts(timeline[-1])}"
    base = (args.base or syms[0]).upper()
    if base not in returns:
        raise SystemExit(f"Базовая монета {base} отсутствует среди загруженных.")

    print(f"\nМонеты: {', '.join(syms)}")
    print(f"Период: {period}, точек доходности: {n_points} ({args.interval})")
    by_src = {}
    for sym, src in used.items():
        by_src.setdefault(src, []).append(sym)
    print("Источники: " + "; ".join(f"{src}: {', '.join(ss)}"
                                    for src, ss in by_src.items()))

    matrices = {}
    if args.method in ("pearson", "both"):
        matrices["pearson"] = correlation_matrix(returns)
    if args.method in ("spearman", "both"):
        matrices["spearman"] = correlation_matrix(returns, use_ranks=True)
    main_matrix = matrices.get("pearson") or matrices["spearman"]

    titles = {"pearson": "Корреляция Пирсона (лог-доходности)",
              "spearman": "Ранговая корреляция Спирмена"}
    for name, m in matrices.items():
        print_matrix(m, syms, titles[name])

    pairs = sorted_pairs(main_matrix, syms, n_points)
    print_top_pairs(pairs, args.top)

    clusters = find_clusters(main_matrix, syms, args.cluster_min)
    print_clusters(clusters)

    betas = {s: beta(returns[s], returns[base]) for s in syms if s != base}
    print_beta(betas, base)

    lags = {}
    if args.lag:
        lags = {s: lead_lag(returns[base], returns[s], args.lag)
                for s in syms if s != base}
        print_lead_lag(lags, base, args.lag)

    rolling, dates = {}, []
    if args.rolling:
        if args.rolling >= n_points:
            raise SystemExit(f"Окно {args.rolling} больше числа точек ({n_points}).")
        rolling = {s: rolling_correlation(returns[base], returns[s], args.rolling)
                   for s in syms if s != base}
        dates = [fmt_ts(ms) for ms in timeline[args.rolling:]]
        print_rolling(rolling, base, args.rolling)

    ctx = {
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "params": {"interval": args.interval, "days": args.days, "method": args.method,
                   "quote": args.quote.upper(), "rolling": args.rolling,
                   "lag": args.lag, "top": args.top},
        "syms": syms, "n_points": n_points, "period": period, "sources": used,
        "matrices": matrices, "pairs": pairs, "clusters": clusters,
        "betas": betas, "base": base, "lags": lags,
        "rolling": rolling, "dates": dates,
    }

    print()
    if args.csv:
        write_csv(main_matrix, syms, args.csv)
    if args.json:
        write_json(ctx, args.json)
    if args.html:
        write_html(ctx, args.html)

    return check_alerts(alerts, main_matrix, syms)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Поиск корреляций между криптовалютами "
                    "(Binance с фолбэком на CoinGecko).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS),
                        help="монеты через запятую")
    parser.add_argument("--quote", default="USDT", help="котируемая валюта")
    parser.add_argument("--days", type=int, default=90, help="глубина истории в днях")
    parser.add_argument("--interval", default="1d", choices=sorted(INTERVAL_MS),
                        help="таймфрейм свечей")
    parser.add_argument("--method", default="pearson",
                        choices=["pearson", "spearman", "both"],
                        help="метод расчёта корреляции")
    parser.add_argument("--source", default="auto",
                        choices=["auto", "binance", "coingecko"],
                        help="источник данных (auto: binance, затем coingecko)")
    parser.add_argument("--api", metavar="URL",
                        help="свой базовый URL API (зеркало или прокси)")
    parser.add_argument("--rolling", type=int, metavar="WINDOW",
                        help="окно скользящей корреляции (в свечах)")
    parser.add_argument("--lag", type=int, metavar="N",
                        help="lead-lag анализ: перебор лагов до ±N свечей")
    parser.add_argument("--base", help="базовая монета для беты/лагов/скользящей "
                                       "(по умолчанию первая)")
    parser.add_argument("--cluster-min", type=float, default=0.7, metavar="R",
                        help="порог средней корреляции для объединения в кластер")
    parser.add_argument("--top", type=int, default=5,
                        help="сколько пар показывать в рейтингах")
    parser.add_argument("--csv", metavar="FILE", help="сохранить матрицу в CSV")
    parser.add_argument("--json", metavar="FILE",
                        help="сохранить полный результат в JSON ('-' = stdout)")
    parser.add_argument("--html", metavar="FILE",
                        help="сохранить HTML-отчёт с тепловой картой и графиками")
    parser.add_argument("--alert", action="append", default=[], metavar="EXPR",
                        help="алерт вида BTC/ETH<0.7 (можно несколько); "
                             "при срабатывании код выхода 2")
    parser.add_argument("--watch", type=int, metavar="SEC",
                        help="повторять анализ каждые SEC секунд (Ctrl+C для выхода)")
    parser.add_argument("--cache-ttl", type=float, default=900, metavar="SEC",
                        help="время жизни кэша ответов API")
    parser.add_argument("--no-cache", action="store_true", help="не использовать кэш")
    args = parser.parse_args()

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if len(symbols) < 2:
        parser.error("укажите минимум две монеты")
    limit = args.days * DAY_MS // INTERVAL_MS[args.interval] + 1
    if limit < 3:
        parser.error("слишком короткий период для выбранного таймфрейма")
    if limit > MAX_CANDLES:
        parser.error(f"слишком много свечей ({limit} > {MAX_CANDLES}); "
                     "уменьшите --days или укрупните --interval")
    if args.rolling is not None and args.rolling < 2:
        parser.error("окно --rolling должно быть не меньше 2")
    if args.lag is not None and args.lag < 1:
        parser.error("--lag должен быть не меньше 1")
    if args.watch and not args.alert:
        print("Подсказка: --watch обычно используют вместе с --alert.", file=sys.stderr)

    try:
        alerts = [parse_alert(e) for e in args.alert]
    except ValueError as exc:
        parser.error(str(exc))
    sources = make_sources(args.source, args.api)

    if not args.watch:
        triggered = run_analysis(args, sources, symbols, alerts)
        for msg in triggered:
            print(msg)
        sys.exit(2 if triggered else 0)

    try:
        while True:
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            print(f"\n--- цикл {stamp} ---")
            try:
                triggered = run_analysis(args, sources, symbols, alerts)
                for msg in triggered:
                    print(f"!!! {msg}")
            except (SystemExit, ConnectionError) as exc:
                print(f"цикл пропущен: {exc}", file=sys.stderr)
            time.sleep(args.watch)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
