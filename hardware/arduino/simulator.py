"""
GridSense — Arduino Simulator
hardware/arduino/simulator.py

Simula as leituras que o Arduino enviaria via serial.
Interface idêntica ao SerialReader real: basta trocar
ArduinoSimulator por SerialReader quando o hardware chegar.

Saída por leitura (dict):
    {
        "timestamp": "2024-01-01T12:00:00.123456",
        "voltage":   220.3,   # V
        "current":   1.45,    # A
        "power":     319.4,   # W  (calculado)
        "status":    "ok"     # ok | warning | error
    }
"""

import time
import math
import random
from datetime import datetime
from typing import Iterator


# ── Perfis de carga ────────────────────────────────────────────────────────────
# Cada perfil define o comportamento da corrente ao longo do tempo.
# Facilita testes do dashboard sem precisar do hardware.

PROFILES = {
    "idle":       {"base_current": 0.3,  "noise": 0.05, "drift": 0.0},
    "normal":     {"base_current": 1.5,  "noise": 0.15, "drift": 0.1},
    "heavy_load": {"base_current": 8.0,  "noise": 0.5,  "drift": 0.3},
    "spike":      {"base_current": 1.5,  "noise": 0.15, "drift": 0.1},  # picos aleatórios
}


class ArduinoSimulator:
    """
    Simula o Arduino + sensores (tensão AC e corrente).

    Uso:
        sim = ArduinoSimulator(profile="normal")
        for reading in sim.stream(interval=1.0):
            print(reading)

    Troca futura para hardware real:
        Substitua esta classe por SerialReader(port="COM3", baudrate=9600)
        mantendo o mesmo método .stream() — o resto do pipeline não muda.
    """

    # Limites de alerta (mesmos que serão usados no relé na V3)
    VOLTAGE_NOMINAL = 220.0   # V
    VOLTAGE_TOLERANCE = 0.10  # ±10%
    CURRENT_MAX = 10.0        # A
    POWER_MAX = 2200.0        # W

    def __init__(self, profile: str = "normal", seed: int | None = None):
        """
        Args:
            profile: "idle" | "normal" | "heavy_load" | "spike"
            seed:    semente para reprodutibilidade nos testes
        """
        if profile not in PROFILES:
            raise ValueError(f"Perfil '{profile}' inválido. Use: {list(PROFILES.keys())}")

        self.profile = PROFILES[profile]
        self.profile_name = profile
        self._rng = random.Random(seed)
        self._tick = 0

    # ── Geração de valores ─────────────────────────────────────────────────────

    def _generate_voltage(self) -> float:
        """
        Tensão AC com variação senoidal lenta (simula flutuação da rede)
        mais ruído gaussiano pequeno.
        """
        slow_wave = math.sin(self._tick * 0.05) * 3.0          # ±3V ciclo lento
        noise = self._rng.gauss(0, 0.8)                        # ruído ±0.8V
        voltage = self.VOLTAGE_NOMINAL + slow_wave + noise
        return round(max(180.0, min(260.0, voltage)), 2)        # clamp seguro

    def _generate_current(self) -> float:
        """
        Corrente com deriva temporal e ruído.
        Perfil 'spike' injeta picos aleatórios ocasionais.
        """
        p = self.profile
        drift = math.sin(self._tick * 0.02) * p["drift"]
        noise = self._rng.gauss(0, p["noise"])
        current = p["base_current"] + drift + noise

        # Picos aleatórios (~5% das leituras no perfil spike)
        if self.profile_name == "spike" and self._rng.random() < 0.05:
            current += self._rng.uniform(3.0, 6.0)

        return round(max(0.0, min(self.CURRENT_MAX, current)), 3)

    def _calculate_power(self, voltage: float, current: float) -> float:
        """P = V × I (fator de potência unitário na V1; fp real na V2)."""
        return round(voltage * current, 2)

    def _determine_status(self, voltage: float, current: float, power: float) -> str:
        """Classifica a leitura: ok / warning / error."""
        v_low  = self.VOLTAGE_NOMINAL * (1 - self.VOLTAGE_TOLERANCE)
        v_high = self.VOLTAGE_NOMINAL * (1 + self.VOLTAGE_TOLERANCE)

        if current >= self.CURRENT_MAX or power >= self.POWER_MAX:
            return "error"
        if not (v_low <= voltage <= v_high) or current >= self.CURRENT_MAX * 0.85:
            return "warning"
        return "ok"

    # ── Interface pública ──────────────────────────────────────────────────────

    def read_once(self) -> dict:
        """Retorna uma única leitura (sem loop)."""
        self._tick += 1
        voltage = self._generate_voltage()
        current = self._generate_current()
        power   = self._calculate_power(voltage, current)
        status  = self._determine_status(voltage, current, power)

        return {
            "timestamp": datetime.now().isoformat(),
            "voltage":   voltage,
            "current":   current,
            "power":     power,
            "status":    status,
        }

    def stream(self, interval: float = 1.0) -> Iterator[dict]:
        """
        Gerador infinito de leituras. Use em loops ou com next().

        Args:
            interval: segundos entre leituras (padrão 1s)

        Yields:
            dict com timestamp, voltage, current, power, status
        """
        while True:
            yield self.read_once()
            time.sleep(interval)

    def burst(self, n: int) -> list[dict]:
        """Gera n leituras instantâneas (sem delay). Útil para testes."""
        return [self.read_once() for _ in range(n)]

    def __repr__(self) -> str:
        return f"ArduinoSimulator(profile='{self.profile_name}')"


# ── Execução direta ────────────────────────────────────────────────────────────
# Execute com:  python hardware/arduino/simulator.py
# Ctrl+C para parar.

if __name__ == "__main__":
    import json

    print("GridSense — Simulador Arduino")
    print(f"Perfil: normal | Intervalo: 1s | Ctrl+C para parar\n")
    print(f"{'TIMESTAMP':<27} {'V':>7} {'A':>7} {'W':>9}  STATUS")
    print("─" * 62)

    sim = ArduinoSimulator(profile="normal")

    try:
        for reading in sim.stream(interval=1.0):
            ts  = reading["timestamp"][:19]
            v   = reading["voltage"]
            i   = reading["current"]
            p   = reading["power"]
            st  = reading["status"]

            status_icon = {"ok": "✓", "warning": "⚠", "error": "✗"}.get(st, "?")
            print(f"{ts}  {v:>7.2f}V  {i:>6.3f}A  {p:>8.2f}W  {status_icon} {st}")

    except KeyboardInterrupt:
        print("\nSimulador encerrado.")