"""Logs coloridos para a demonstração ao vivo, usando Rich.

Convenção: cada worker tem uma cor fixa. O driver imprime em branco/negrito.
Logs vindos de processos workers viajam por uma fila (`log_queue`) e são
impressos pelo processo principal através de `log_worker(...)`. Assim a
saída em terminal sai ordenada apesar do paralelismo entre processos.
"""

from __future__ import annotations

import time
from typing import Optional

from rich.console import Console

CONSOLE = Console()

# Cores fixas por worker — `(worker_id - 1) % len(WORKER_COLORS)`
WORKER_COLORS = [
    "bright_red",
    "bright_blue",
    "bright_green",
    "bright_magenta",
    "bright_yellow",
    "bright_cyan",
    "red",
    "blue",
    "green",
    "magenta",
]


def color_for_worker(worker_id: int) -> str:
    return WORKER_COLORS[(worker_id - 1) % len(WORKER_COLORS)]


def now(t: Optional[float] = None) -> str:
    """Timestamp HH:MM:SS.mmm. Se `t` for fornecido, formata aquele instante
    (útil para preservar o horário em que o worker DE FATO emitiu o log,
    não o horário em que a thread de log pump processou)."""
    if t is None:
        t = time.time()
    ms = int((t - int(t)) * 1000)
    return f"{time.strftime('%H:%M:%S', time.localtime(t))}.{ms:03d}"


def log_driver(msg: str, console: Optional[Console] = None) -> None:
    (console or CONSOLE).print(
        f"[dim]{now()}[/dim] [bold white][DRIVER][/bold white] {msg}",
        highlight=False,
    )


def log_worker(
    worker_id: int,
    pid: int,
    msg: str,
    console: Optional[Console] = None,
    ts: Optional[float] = None,
) -> None:
    color = color_for_worker(worker_id)
    (console or CONSOLE).print(
        f"[dim]{now(ts)}[/dim] [{color}][WORKER-{worker_id} PID={pid}][/{color}] {msg}",
        highlight=False,
    )


def log_event(
    msg: str, style: str = "bold yellow", console: Optional[Console] = None
) -> None:
    (console or CONSOLE).print(
        f"[dim]{now()}[/dim] [{style}]{msg}[/{style}]",
        highlight=False,
    )


def log_stage_start(
    stage_id: int,
    num_partitions: int,
    kind: str,
    console: Optional[Console] = None,
) -> None:
    (console or CONSOLE).rule(
        f"[bold yellow]Stage {stage_id} ({kind})[/bold yellow] — "
        f"{num_partitions} partições em paralelo",
        style="yellow",
    )


def log_stage_end(
    stage_id: int, duration: float, console: Optional[Console] = None
) -> None:
    (console or CONSOLE).print(
        f"[dim]{now()}[/dim] [bold green]✓ Stage {stage_id} concluído em "
        f"{duration*1000:.0f}ms[/bold green]",
        highlight=False,
    )
