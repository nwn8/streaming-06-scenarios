# streaming/visualizations/live_visualizations_bitcoin.py

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt


def init_live_chart() -> tuple[Any, Any, list[int], list[float]]:
    """Initialize a live-updating Bitcoin price chart."""
    plt.ion()
    figure, axis = plt.subplots(figsize=(10, 6))
    axis.set_title("Live Bitcoin Price")
    axis.set_xlabel("Message Number")
    axis.set_ylabel("Price (USD)")
    axis.grid(True)

    x_values: list[int] = []
    y_values: list[float] = []
    return figure, axis, x_values, y_values


def update_live_chart(
    *,
    figure: Any,
    axis: Any,
    x_values: list[int],
    y_values: list[float],
    message: dict[str, Any],
) -> None:
    """Update the live Bitcoin price chart with one validated message."""
    price = message.get("price")
    if price is None:
        return

    x_values.append(len(x_values) + 1)
    y_values.append(float(price))

    axis.clear()
    axis.plot(x_values, y_values, marker="o", linestyle="-", color="orange")
    axis.set_title("Live Bitcoin Price")
    axis.set_xlabel("Message Number")
    axis.set_ylabel("Price (USD)")
    axis.grid(True)

    if y_values:
        latest_price = y_values[-1]
        axis.legend([f"Latest price: ${latest_price:,.2f}"], loc="upper left")

    figure.tight_layout()
    figure.canvas.draw()
    figure.canvas.flush_events()
    plt.pause(0.01)


def save_live_chart(*, figure: Any, chart_path: Path) -> None:
    """Save the current live chart image to disk."""
    figure.tight_layout()
    figure.savefig(chart_path)


def close_live_chart() -> None:
    """Close all matplotlib chart windows."""
    plt.ioff()
    plt.close("all")
