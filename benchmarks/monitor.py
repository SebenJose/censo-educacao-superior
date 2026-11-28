"""Mede memória máxima (RSS da árvore de processos) e uso de CPU durante um trecho de código."""
from __future__ import annotations

import os
import threading
import time

import psutil


class Monitor:
    """Amostra a árvore de processos (Python + JVM do Spark, se houver) a cada `intervalo` segundos."""

    def __init__(self, intervalo: float = 0.2):
        self.intervalo = intervalo
        self.pico_mb = 0.0
        self._cpu_ini = self._cpu_fim = 0.0
        self._t_ini = self._t_fim = 0.0
        self._parar = threading.Event()

    def _arvore(self):
        raiz = psutil.Process(os.getpid())
        return [raiz, *raiz.children(recursive=True)]

    def _cpu(self) -> float:
        total = 0.0
        for p in self._arvore():
            try:
                t = p.cpu_times()
                total += t.user + t.system
            except psutil.Error:
                pass
        return total

    def _amostrar(self):
        while not self._parar.is_set():
            rss = 0
            for p in self._arvore():
                try:
                    rss += p.memory_info().rss
                except psutil.Error:
                    pass
            self.pico_mb = max(self.pico_mb, rss / 2**20)
            self._parar.wait(self.intervalo)  # acorda na hora quando o trecho medido termina

    def __enter__(self):
        self._cpu_ini = self._cpu()
        self._thread = threading.Thread(target=self._amostrar, daemon=True)
        self._thread.start()
        self._t_ini = time.perf_counter()
        return self

    def __exit__(self, *exc):
        # O cronômetro para ANTES de esperar a thread de amostragem: antes, o tempo incluía o restante do
        # sleep da thread (até ~0,4 s), o que virava um piso artificial de 0,40 s no DuckDB.
        self._t_fim = time.perf_counter()
        self._parar.set()
        self._thread.join()
        self._cpu_fim = self._cpu()

    @property
    def tempo_s(self) -> float:
        return self._t_fim - self._t_ini

    @property
    def cpu_pct(self) -> float:
        """CPU usada / tempo de parede (100% = 1 núcleo ocupado o tempo todo)."""
        return 100 * (self._cpu_fim - self._cpu_ini) / max(self.tempo_s, 1e-9)
