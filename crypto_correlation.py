#!/usr/bin/env python3
"""
crypto_correlation.py — инструмент поиска корреляций на крипторынке.

Загружает исторические цены с публичного API Binance (ключ не нужен),
считает корреляции логарифмических доходностей между монетами и выводит:

  * матрицу корреляций (Пирсон и/или Спирмен) с цветовой подсветкой;
  * рейтинг самых сильных и самых слабых/отрицательных пар;
  * скользящую корреляцию каждой монеты к базовой (спарклайны);
  * экспорт матрицы в CSV.

Зависимости: только стандартная библиотека Python 3.8+.

Примеры:
    python3 crypto_correlation.py
    python3 crypto_correlation.py --symbols BTC,ETH,SOL,BNB,XRP --days 180
    python3 crypto_correlation.py --interval 4h --method spearman
    python3 crypto_correlation.py --rolling 30 --base BTC
    python3 crypto_correlation.py --csv matrix.csv
"""

import argparse
import csv
import json
import math
import statistics
import sys
import urllib.error
import urllib.parse
import urllib.request

BINANCE_ENDPOINTS = [
    "https://api.binance.com",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://data-api.binance.vision",
]

DEFAULT_SYMBOLS = ["BTC", "ETH", "BNB", "SOL", "XRP", "ADA", "DOGE", "AVAX", "DOT", "LINK"]

INTERVAL_MS = {
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
    "1w": 604_800_000,
}


# ----------------------------------------------------------------------------
# Загрузка данных
# ----------------------------------------------------------------------------

def fetch_klines(symbol: str, interval: str, limit: int,
                 endpoints: list = None) -> list:
    """Возвращает список свечей [(close_time_ms, close_price), ...]."""
    params = urllib.parse.urlencode(
        {"symbol": symbol, "interval": interval, "limit": limit}
    )
    last_error = None
    for base in endpoints or BINANCE_ENDPOINTS:
        url = f"{base}/api/v3/klines?{params}"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "crypto-correlation-tool"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode())
            return [(int(k[6]), float(k[4])) for k in data]
        except urllib.error.HTTPError as exc:
            if exc.code in (400, 404):  # неизвестный тикер — нет смысла пробовать зеркала
                raise ValueError(f"Binance не знает пару {symbol}") from exc
            last_error = exc
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = exc
    raise ConnectionError(f"Не удалось получить данные для {symbol}: {last_error}")


def load_prices(symbols: list, quote: str, interval: str, limit: int,
                endpoints: list = None) -> dict:
    """Загружает и выравнивает по времени цены закрытия всех монет.

    Возвращает {монета: [цены]}, где все списки одинаковой длины и
    соответствуют одним и тем же моментам времени.
    """
    series = {}
    for sym in symbols:
        pair = f"{sym.upper()}{quote.upper()}"
        print(f"  загрузка {pair}...", file=sys.stderr)
        try:
            series[sym.upper()] = dict(fetch_klines(pair, interval, limit, endpoints))
        except ValueError as exc:
            print(f"  ! {exc} — пропускаю", file=sys.stderr)

    if len(series) < 2:
        raise SystemExit("Нужно минимум две монеты с доступными данными.")

    # Пересечение временных меток: у молодых монет история короче.
    common = set.intersection(*(set(s.keys()) for s in series.values()))
    if len(common) < 3:
        raise SystemExit("Слишком мало общих точек данных между монетами.")
    timeline = sorted(common)
    return {sym: [s[t] for t in timeline] for sym, s in series.items()}


# ----------------------------------------------------------------------------
# Математика
# ----------------------------------------------------------------------------

def log_returns(prices: list) -> list:
    return [math.log(b / a) for a, b in zip(prices, prices[1:]) if a > 0 and b > 0]


def pearson(x: list, y: list) -> float:
    n = len(x)
    mx, my = statistics.fmean(x), statistics.fmean(y)
    cov = sum((a - mx) * (b - my) for a, b in zip(x, y))
    sx = math.sqrt(sum((a - mx) ** 2 for a in x))
    sy = math.sqrt(sum((b - my) ** 2 for b in y))
    if sx == 0 or sy == 0:
        return float("nan")
    return cov / (sx * sy)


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


def spearman(x: list, y: list) -> float:
    return pearson(ranks(x), ranks(y))


def correlation_matrix(returns: dict, method) -> dict:
    syms = list(returns)
    matrix = {}
    for i, a in enumerate(syms):
        for b in syms[i:]:
            c = 1.0 if a == b else method(returns[a], returns[b])
            matrix[(a, b)] = matrix[(b, a)] = c
    return matrix


def rolling_correlation(x: list, y: list, window: int) -> list:
    return [
        pearson(x[i - window:i], y[i - window:i])
        for i in range(window, len(x) + 1)
    ]


# ----------------------------------------------------------------------------
# Вывод
# ----------------------------------------------------------------------------

USE_COLOR = sys.stdout.isatty()


def colorize(value: float) -> str:
    """Ячейка матрицы с цветом от красного (-1) через серый (0) к зелёному (+1)."""
    if math.isnan(value):
        return "   n/a"
    text = f"{value:+.2f}".rjust(6)
    if not USE_COLOR:
        return text
    if value >= 0.8:
        code = "38;5;46"    # ярко-зелёный
    elif value >= 0.5:
        code = "38;5;76"
    elif value >= 0.2:
        code = "38;5;108"
    elif value > -0.2:
        code = "38;5;245"   # серый
    elif value > -0.5:
        code = "38;5;173"
    else:
        code = "38;5;196"   # красный
    return f"\033[{code}m{text}\033[0m"


def print_matrix(matrix: dict, syms: list, title: str) -> None:
    width = max(6, max(len(s) for s in syms) + 1)
    print(f"\n=== {title} ===")
    print(" " * width + "".join(s.rjust(7) for s in syms))
    for a in syms:
        row = "".join(" " + colorize(matrix[(a, b)]) for b in syms)
        print(a.rjust(width) + row)


def print_top_pairs(matrix: dict, syms: list, count: int) -> None:
    pairs = sorted(
        (
            (matrix[(a, b)], a, b)
            for i, a in enumerate(syms)
            for b in syms[i + 1:]
            if not math.isnan(matrix[(a, b)])
        ),
        reverse=True,
    )
    if not pairs:
        return
    print("\n=== Самые коррелированные пары ===")
    for c, a, b in pairs[:count]:
        print(f"  {a}/{b}: {colorize(c)}")
    print("\n=== Наименее коррелированные пары (кандидаты для диверсификации) ===")
    for c, a, b in pairs[-count:]:
        print(f"  {a}/{b}: {colorize(c)}")


SPARK_CHARS = "▁▂▃▄▅▆▇█"


def sparkline(values: list) -> str:
    # Корреляция лежит в [-1, 1] — фиксированная шкала, чтобы графики были сравнимы.
    out = []
    for v in values:
        if math.isnan(v):
            out.append(" ")
        else:
            idx = min(len(SPARK_CHARS) - 1, int((v + 1) / 2 * len(SPARK_CHARS)))
            out.append(SPARK_CHARS[idx])
    return "".join(out)


def print_rolling(returns: dict, base: str, window: int, max_width: int = 60) -> None:
    print(f"\n=== Скользящая корреляция к {base} (окно {window}, шкала -1..+1) ===")
    base_r = returns[base]
    for sym, r in returns.items():
        if sym == base:
            continue
        series = rolling_correlation(base_r, r, window)
        if not series:
            print(f"  {sym}: недостаточно данных для окна {window}")
            continue
        shown = series[-max_width:]
        last = series[-1]
        print(f"  {sym.rjust(6)} {sparkline(shown)} сейчас: {colorize(last)}")


def write_csv(matrix: dict, syms: list, path: str) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([""] + syms)
        for a in syms:
            writer.writerow([a] + [f"{matrix[(a, b)]:.4f}" for b in syms])
    print(f"\nМатрица сохранена в {path}")


# ----------------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Поиск корреляций между криптовалютами (данные: Binance).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS),
                        help="монеты через запятую")
    parser.add_argument("--quote", default="USDT", help="котируемая валюта")
    parser.add_argument("--days", type=int, default=90,
                        help="глубина истории в днях")
    parser.add_argument("--interval", default="1d", choices=sorted(INTERVAL_MS),
                        help="таймфрейм свечей")
    parser.add_argument("--method", default="pearson",
                        choices=["pearson", "spearman", "both"],
                        help="метод расчёта корреляции")
    parser.add_argument("--rolling", type=int, metavar="WINDOW",
                        help="окно скользящей корреляции (в свечах)")
    parser.add_argument("--base", default=None,
                        help="базовая монета для скользящей корреляции "
                             "(по умолчанию первая из списка)")
    parser.add_argument("--top", type=int, default=5,
                        help="сколько пар показывать в рейтингах")
    parser.add_argument("--csv", metavar="FILE", help="сохранить матрицу в CSV")
    parser.add_argument("--api", metavar="URL",
                        help="свой базовый URL API (зеркало Binance или прокси "
                             "с совместимым /api/v3/klines)")
    args = parser.parse_args()

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if len(symbols) < 2:
        parser.error("укажите минимум две монеты")

    limit = min(1000, args.days * 86_400_000 // INTERVAL_MS[args.interval] + 1)
    if limit < 3:
        parser.error("слишком короткий период для выбранного таймфрейма")

    print(f"Загрузка {len(symbols)} монет, {args.interval} x {limit} свечей...",
          file=sys.stderr)
    endpoints = [args.api.rstrip("/")] if args.api else None
    prices = load_prices(symbols, args.quote, args.interval, limit, endpoints)
    syms = list(prices)
    returns = {s: log_returns(p) for s, p in prices.items()}

    n_points = len(next(iter(returns.values())))
    print(f"\nМонеты: {', '.join(syms)}")
    print(f"Точек доходности: {n_points} (таймфрейм {args.interval})")

    methods = []
    if args.method in ("pearson", "both"):
        methods.append(("Корреляция Пирсона (лог-доходности)", pearson))
    if args.method in ("spearman", "both"):
        methods.append(("Ранговая корреляция Спирмена", spearman))

    main_matrix = None
    for title, fn in methods:
        matrix = correlation_matrix(returns, fn)
        print_matrix(matrix, syms, title)
        if main_matrix is None:
            main_matrix = matrix

    print_top_pairs(main_matrix, syms, args.top)

    if args.rolling:
        base = (args.base or syms[0]).upper()
        if base not in returns:
            parser.error(f"базовая монета {base} отсутствует среди загруженных")
        if args.rolling >= n_points:
            parser.error(f"окно {args.rolling} больше числа точек ({n_points})")
        print_rolling(returns, base, args.rolling)

    if args.csv:
        write_csv(main_matrix, syms, args.csv)


if __name__ == "__main__":
    main()
