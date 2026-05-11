"""
GridSense — Camada de Aquisição
acquisition/serial_reader.py

Define a interface comum DataSource e duas implementações:
  · SimulatedSource  → usa ArduinoSimulator (sem hardware)
  · SerialSource     → usa pyserial (Arduino real, V1 hardware)

O resto do pipeline (ProcessingEngine, Dashboard) só conhece
DataSource — nunca sabe se está falando com o simulador ou
com o Arduino real. Troca = 1 linha de código.
"""

from __future__ import annotations

import time
import threading
from abc import ABC, abstractmethod
from collections import deque
from datetime import datetime
from typing import Iterator

# ── Interface comum ────────────────────────────────────────────────────────────

class DataSource(ABC):
    """
    Contrato que toda fonte de dados deve cumprir.
    Implementado por SimulatedSource e SerialSource.
    """

    @abstractmethod
    def read_once(self) -> dict:
        """Retorna uma leitura imediata."""
        ...

    @abstractmethod
    def stream(self, interval: float = 1.0) -> Iterator[dict]:
        """Gerador infinito de leituras."""
        ...

    @abstractmethod
    def is_connected(self) -> bool:
        """True se a fonte está disponível e funcionando."""
        ...

    @abstractmethod
    def close(self) -> None:
        """Libera recursos."""
        ...


# ── Implementação 1: Simulador ─────────────────────────────────────────────────

class SimulatedSource(DataSource):
    """
    Fonte simulada — não precisa de hardware.
    Substitua por SerialSource quando o Arduino chegar.

    Uso:
        source = SimulatedSource(profile="normal")
        for reading in source.stream(interval=1.0):
            process(reading)
    """

    def __init__(self, profile: str = "normal", seed: int | None = None):
        # Import local para não quebrar se o simulador não estiver no path ainda
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'hardware', 'arduino'))
        from simulator import ArduinoSimulator

        self._sim = ArduinoSimulator(profile=profile, seed=seed)
        self._connected = True

    def read_once(self) -> dict:
        return self._sim.read_once()

    def stream(self, interval: float = 1.0) -> Iterator[dict]:
        return self._sim.stream(interval=interval)

    def is_connected(self) -> bool:
        return self._connected

    def close(self) -> None:
        self._connected = False

    def __repr__(self) -> str:
        return f"SimulatedSource(profile='{self._sim.profile_name}')"


# ── Implementação 2: Arduino Real (descomente quando tiver o hardware) ─────────

class SerialSource(DataSource):
    """
    Fonte real via pyserial.
    Interface idêntica a SimulatedSource — troca direta na V1 hardware.

    Protocolo esperado do Arduino (1 linha JSON por leitura):
        {"v": 220.5, "i": 1.45, "p": 319.7}

    Uso:
        source = SerialSource(port="COM3", baudrate=9600)
        for reading in source.stream(interval=1.0):
            process(reading)
    """

    def __init__(self, port: str, baudrate: int = 9600, timeout: float = 2.0):
        try:
            import serial  # pip install pyserial
            self._serial = serial.Serial(port, baudrate, timeout=timeout)
            self._connected = True
            time.sleep(2.0)  # aguarda Arduino reiniciar após conexão
            print(f"[SerialSource] Conectado em {port} @ {baudrate} baud")
        except ImportError:
            raise RuntimeError("pyserial não instalado. Execute: pip install pyserial")
        except Exception as e:
            self._connected = False
            raise RuntimeError(f"Falha ao conectar em {port}: {e}")

    def _parse_line(self, raw: str) -> dict | None:
        """Converte linha JSON do Arduino em dict padronizado."""
        import json
        try:
            data = json.loads(raw.strip())
            voltage = float(data.get("v", 0))
            current = float(data.get("i", 0))
            power   = float(data.get("p", voltage * current))

            # Classifica status (mesma lógica do simulador)
            if current >= 10.0 or power >= 2200.0:
                status = "error"
            elif not (198 <= voltage <= 242) or current >= 8.5:
                status = "warning"
            else:
                status = "ok"

            return {
                "timestamp": datetime.now().isoformat(),
                "voltage":   round(voltage, 2),
                "current":   round(current, 3),
                "power":     round(power, 2),
                "status":    status,
            }
        except (json.JSONDecodeError, KeyError, ValueError):
            return None  # linha malformada — descarta silenciosamente

    def read_once(self) -> dict:
        if not self._connected:
            raise RuntimeError("SerialSource não está conectado.")
        raw = self._serial.readline().decode("utf-8", errors="ignore")
        parsed = self._parse_line(raw)
        if parsed is None:
            # Tenta próxima linha em caso de lixo
            return self.read_once()
        return parsed

    def stream(self, interval: float = 1.0) -> Iterator[dict]:
        while self._connected:
            try:
                reading = self.read_once()
                yield reading
                time.sleep(interval)
            except Exception as e:
                print(f"[SerialSource] Erro na leitura: {e}")
                time.sleep(0.5)

    def is_connected(self) -> bool:
        return self._connected and self._serial.is_open

    def close(self) -> None:
        if hasattr(self, "_serial") and self._serial.is_open:
            self._serial.close()
        self._connected = False

    def __repr__(self) -> str:
        return f"SerialSource(port='{self._serial.port}')"


# ── Buffer thread-safe (usado pelo Dashboard) ──────────────────────────────────

class AcquisitionBuffer:
    """
    Roda a aquisição em background e mantém as últimas N leituras
    disponíveis para o Dashboard sem bloquear a UI.

    Uso:
        buffer = AcquisitionBuffer(source=SimulatedSource(), maxlen=100)
        buffer.start()

        # Em outro lugar (Dashboard):
        latest = buffer.latest()       # última leitura
        history = buffer.history()     # todas as leituras no buffer
        buffer.stop()
    """

    def __init__(self, source: DataSource, maxlen: int = 200, interval: float = 1.0):
        self._source   = source
        self._buffer   = deque(maxlen=maxlen)
        self._interval = interval
        self._running  = False
        self._thread: threading.Thread | None = None
        self._lock     = threading.Lock()

    def start(self) -> None:
        """Inicia aquisição em thread separada."""
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._acquire_loop, daemon=True)
        self._thread.start()
        print(f"[AcquisitionBuffer] Iniciado | fonte: {self._source}")

    def stop(self) -> None:
        """Para a aquisição e fecha a fonte."""
        self._running = False
        self._source.close()
        if self._thread:
            self._thread.join(timeout=3.0)
        print("[AcquisitionBuffer] Encerrado.")

    def _acquire_loop(self) -> None:
        for reading in self._source.stream(interval=self._interval):
            if not self._running:
                break
            with self._lock:
                self._buffer.append(reading)

    def latest(self) -> dict | None:
        """Retorna a leitura mais recente (ou None se vazio)."""
        with self._lock:
            return self._buffer[-1] if self._buffer else None

    def history(self) -> list[dict]:
        """Retorna cópia de todas as leituras no buffer."""
        with self._lock:
            return list(self._buffer)

    def __len__(self) -> int:
        with self._lock:
            return len(self._buffer)


# ── Fábrica: escolhe a fonte automaticamente ───────────────────────────────────

def create_source(
    use_simulator: bool = True,
    profile: str = "normal",
    port: str = "COM3",
    baudrate: int = 9600,
) -> DataSource:
    """
    Ponto único de criação de fonte de dados.

    Args:
        use_simulator: True → SimulatedSource | False → SerialSource
        profile:       perfil do simulador (ignorado se use_simulator=False)
        port:          porta serial (ignorado se use_simulator=True)
        baudrate:      velocidade serial (ignorado se use_simulator=True)

    Returns:
        DataSource pronto para uso
    """
    if use_simulator:
        print(f"[GridSense] Modo simulação | perfil: {profile}")
        return SimulatedSource(profile=profile)
    else:
        print(f"[GridSense] Modo hardware | porta: {port}")
        return SerialSource(port=port, baudrate=baudrate)


# ── Execução direta ────────────────────────────────────────────────────────────
# python acquisition/serial_reader.py

if __name__ == "__main__":
    print("GridSense — Teste da camada de aquisição")
    print("Usando: SimulatedSource(profile='normal')\n")

    source = create_source(use_simulator=True, profile="normal")
    buf = AcquisitionBuffer(source=source, maxlen=50, interval=1.0)
    buf.start()

    try:
        while True:
            latest = buf.latest()
            if latest:
                st = {"ok": "✓", "warning": "⚠", "error": "✗"}.get(latest["status"], "?")
                print(
                    f"[{latest['timestamp'][11:19]}] "
                    f"{latest['voltage']:>7.2f}V  "
                    f"{latest['current']:>6.3f}A  "
                    f"{latest['power']:>8.2f}W  "
                    f"{st} {latest['status']}  "
                    f"(buffer: {len(buf)} leituras)"
                )
            time.sleep(1.0)
    except KeyboardInterrupt:
        buf.stop()
        print("Encerrado.")