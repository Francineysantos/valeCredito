#!/usr/bin/env python3
"""Launcher para controlar backend FastAPI e frontend Sinatra localmente."""

from __future__ import annotations

import atexit
import ctypes
import os
import queue
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import tkinter as tk
from tkinter import ttk, messagebox, scrolledtext


def detect_root_dir() -> Path:
    """Retorna o diretorio que contem backend/ e frontend/."""
    candidates: List[Path] = []

    if hasattr(sys, "_MEIPASS"):
        candidates.append(Path(getattr(sys, "_MEIPASS")))  # PyInstaller unpack dir

    candidates.append(Path(sys.executable).resolve().parent)
    candidates.append(Path(__file__).resolve().parent)
    candidates.append(Path.cwd())

    checked: List[Path] = []
    for base in candidates:
        if not base or base in checked:
            continue
        checked.append(base)
        if (base / "backend").exists() and (base / "frontend").exists():
            return base

    locations = "\n - ".join(str(path) for path in checked)
    raise FileNotFoundError(
        "Nao foi possivel localizar os diretorios 'backend' e 'frontend'. "
        "Coloque-os ao lado do executavel ou inclua-os com --add-data no PyInstaller.\n"
        "Locais verificados:\n - " + locations,
    )


ROOT_DIR = detect_root_dir()
BACKEND_DIR = ROOT_DIR / "backend"
FRONTEND_DIR = ROOT_DIR / "frontend"
WINDOWS = os.name == "nt"
CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)

BACKEND_HOST = os.environ.get("LAUNCHER_BACKEND_HOST", "127.0.0.1")
BACKEND_PORT = int(os.environ.get("LAUNCHER_BACKEND_PORT", "8000"))
FRONTEND_HOST = os.environ.get("LAUNCHER_FRONTEND_HOST", "127.0.0.1")
FRONTEND_PORT = int(os.environ.get("LAUNCHER_FRONTEND_PORT", "4567"))
BROWSER_URL = os.environ.get(
    "LAUNCHER_BROWSER_URL",
    f"http://{FRONTEND_HOST}:{FRONTEND_PORT}/",
)
STARTUP_TIMEOUT = int(os.environ.get("LAUNCHER_STARTUP_TIMEOUT", "60"))

LOGO_PATH = ROOT_DIR / "logos" / "Logo_bemol.png"
APP_ICON_PATH = ROOT_DIR / "logos" / "chatbot.png"
APP_ICON_BITMAP_PATH = ROOT_DIR / "logos" / "chatbot.ico"

APP_BG = "#0f172a"
CARD_BG = "#1e293b"
PANEL_BG = "#16213b"
ACCENT_COLOR = "#2563eb"
ACCENT_COLOR_ACTIVE = "#1d4ed8"
DANGER_COLOR = "#ef4444"
WARNING_COLOR = "#f97316"
SUCCESS_COLOR = "#22c55e"
TEXT_PRIMARY = "#e2e8f0"
TEXT_SECONDARY = "#94a3b8"
DIVIDER_COLOR = "#27324a"

if WINDOWS:
    try:
        ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("bemol.digitalhub.launcher")
    except Exception:
        pass


def _load_env_file(path: Path, log: Optional[Callable[[str], None]] = None) -> None:
    if not path.exists():
        return
    try:
        text = path.read_text(encoding="utf-8")
    except Exception:
        return
    if log:
        log(f"Carregando variaveis de {path}")
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


def load_env_files(log: Optional[Callable[[str], None]] = None) -> None:
    """Carrega variaveis de ambiente de locais conhecidos."""
    candidates: List[Path] = []
    env_override = os.environ.get("LAUNCHER_ENV_FILE")
    if env_override:
        candidates.append(Path(env_override))
    candidates.append(ROOT_DIR / ".env")
    if getattr(sys, "frozen", False):
        candidates.append(Path(sys.executable).resolve().parent / ".env")
    candidates.append(Path.cwd() / ".env")

    seen: set[Path] = set()
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            resolved = candidate
        if resolved in seen:
            continue
        seen.add(resolved)
        _load_env_file(candidate, log)


def ensure_paths() -> None:
    if not BACKEND_DIR.exists():
        raise FileNotFoundError(f"Diretorio backend nao encontrado: {BACKEND_DIR}")
    if not FRONTEND_DIR.exists():
        raise FileNotFoundError(f"Diretorio frontend nao encontrado: {FRONTEND_DIR}")


def resolve_python_executable() -> str:
    override = os.environ.get("PYTHON_EXECUTABLE")
    if override:
        return override

    if getattr(sys, "frozen", False):
        for candidate in ("python.exe", "python3.exe", "python", "python3"):
            path = shutil.which(candidate)
            if path:
                return path
        raise FileNotFoundError(
            "Python nao encontrado. Defina a variavel PYTHON_EXECUTABLE apontando para o interpretador Python "
            "(ex.: C:\\Python312\\python.exe).",
        )

    return sys.executable


def build_backend_command() -> List[str]:
    python_executable = resolve_python_executable()
    return [
        python_executable,
        "-m",
        "uvicorn",
        "backend.main:app",
        "--host",
        BACKEND_HOST,
        "--port",
        str(BACKEND_PORT),
    ]


def find_bundle_executable() -> Optional[str]:
    override = os.environ.get("BUNDLE_EXECUTABLE")
    if override:
        return override
    for candidate in ("bundle", "bundle.bat", "bundle.cmd"):
        path = shutil.which(candidate)
        if path:
            return path
    return None


def build_frontend_command() -> List[str]:
    bundle_exec = find_bundle_executable()
    args = [
        "exec",
        "ruby",
        "app.rb",
        "-o",
        FRONTEND_HOST,
        "-p",
        str(FRONTEND_PORT),
    ]
    if bundle_exec:
        return [bundle_exec, *args]

    ruby_exec = shutil.which("ruby") or os.environ.get("RUBY_EXECUTABLE")
    if ruby_exec:
        return [ruby_exec, "-S", "bundle", *args]

    raise FileNotFoundError(
        "Bundler nao encontrado. Instale-o (gem install bundler) ou defina BUNDLE_EXECUTABLE.",
    )


def wait_for_http(
    url: str,
    timeout: int,
    name: str,
    processes: Iterable[subprocess.Popen],
    cancel_event: Optional[threading.Event] = None,
) -> None:
    """Espera o servico responder com sucesso dentro do timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cancel_event and cancel_event.is_set():
            raise RuntimeError("Inicializacao cancelada pelo usuario.")
        for proc in processes:
            if proc.poll() is not None:
                raise RuntimeError(f"{name} finalizado antes da disponibilidade (codigo {proc.returncode}).")
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                status = getattr(response, "status", response.getcode())
                if status and status < 500:
                    return
        except urllib.error.HTTPError as exc:
            if exc.code >= 500:
                try:
                    body = exc.read().decode("utf-8", errors="ignore")
                except Exception:  # pragma: no cover - leitura opcional
                    body = ""
                raise RuntimeError(f"{name} respondeu {exc.code} ao acessar {url}. Detalhes: {body.strip()[:500]}")
            # erros 3xx/4xx continuam aguardando
        except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
            pass
        time.sleep(1)
    raise TimeoutError(f"{name} nao respondeu em {timeout} segundos no endereco {url}.")


def terminate_processes(processes: Iterable[subprocess.Popen], timeout: float = 5.0) -> None:
    """Finaliza subprocessos de maneira graciosa."""
    procs = list(processes)
    if not procs:
        return
    for proc in procs:
        if proc.poll() is None:
            if WINDOWS:
                try:
                    proc.send_signal(signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
                except Exception:
                    pass
            else:
                try:
                    proc.terminate()
                except Exception:
                    pass
    deadline = time.time() + timeout
    for proc in procs:
        if proc.poll() is not None:
            continue
        remaining = deadline - time.time()
        if remaining > 0:
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                pass
        if proc.poll() is None:
            try:
                if WINDOWS:
                    try:
                        subprocess.run(
                            ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                            check=False,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                        )
                    except Exception:
                        pass
                else:
                    try:
                        proc.kill()
                    except Exception:
                        pass
            except Exception:
                pass


def launch_services(
    log: Optional[Callable[[str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> List[subprocess.Popen]:
    """Inicia backend e frontend, aguardando disponibilidade."""
    ensure_paths()
    load_env_files(log)

    backend_env: Dict[str, str] = dict(os.environ)
    frontend_env: Dict[str, str] = dict(os.environ)
    frontend_env.setdefault("BACKEND_URL", f"http://{BACKEND_HOST}:{BACKEND_PORT}")

    backend_cmd = build_backend_command()
    if log:
        log(f"Executavel Python: {backend_cmd[0]}")
    frontend_cmd = build_frontend_command()

    processes: List[subprocess.Popen] = []
    try:
        if log:
            log("Iniciando backend FastAPI (uvicorn)...")
        creationflags = CREATE_NEW_PROCESS_GROUP if WINDOWS else 0
        backend_proc = subprocess.Popen(
            backend_cmd,
            cwd=str(ROOT_DIR),
            env=backend_env,
            creationflags=creationflags,
        )
        processes.append(backend_proc)
        if log:
            log(f"Backend iniciado (PID {backend_proc.pid}).")
        if cancel_event and cancel_event.is_set():
            raise RuntimeError("Inicializacao cancelada pelo usuario.")

        if log:
            log("Iniciando frontend Sinatra (bundle exec ruby app.rb)...")
        try:
            frontend_proc = subprocess.Popen(
                frontend_cmd,
                cwd=str(FRONTEND_DIR),
                env=frontend_env,
                creationflags=creationflags,
            )
        except FileNotFoundError as exc:
            raise FileNotFoundError(
                "Falha ao iniciar o frontend. Verifique se o Bundler esta instalado "
                "ou aponte BUNDLE_EXECUTABLE para o comando bundle.",
            ) from exc
        processes.append(frontend_proc)
        if log:
            log(f"Frontend iniciado (PID {frontend_proc.pid}).")
        if cancel_event and cancel_event.is_set():
            raise RuntimeError("Inicializacao cancelada pelo usuario.")

        if log:
            log(f"Aguardando backend em http://{BACKEND_HOST}:{BACKEND_PORT}/health ...")
        wait_for_http(
            f"http://{BACKEND_HOST}:{BACKEND_PORT}/health",
            STARTUP_TIMEOUT,
            "Backend",
            [backend_proc],
            cancel_event=cancel_event,
        )
        if log:
            log("Backend disponivel.")

        if log:
            log(f"Aguardando frontend em http://{FRONTEND_HOST}:{FRONTEND_PORT}/ ...")
        wait_for_http(
            f"http://{FRONTEND_HOST}:{FRONTEND_PORT}/",
            STARTUP_TIMEOUT,
            "Frontend",
            [frontend_proc],
            cancel_event=cancel_event,
        )
        if log:
            log("Frontend disponivel.")

        return processes
    except Exception:
        terminate_processes(processes)
        raise


class LauncherApp:
    """Interface Tkinter para controlar os servicos."""

    def __init__(self) -> None:
        self.root = tk.Tk()
        self.root.title("Launcher ZVC Extrato")
        self.root.configure(bg=APP_BG)
        self.root.geometry("760x540")
        self.root.minsize(720, 520)
        self.root.resizable(False, False)

        self.logo_header_base: Optional[tk.PhotoImage] = None
        self.logo_header_image: Optional[tk.PhotoImage] = None
        self.logo_icon_base: Optional[tk.PhotoImage] = None
        self.logo_icon_image: Optional[tk.PhotoImage] = None

        self._load_branding()
        self._setup_theme()

        self.status_var = tk.StringVar(value="Parado")
        self.starting = False
        self.running = False
        self.stop_in_progress = False
        self.browser_opened = False

        self.process_lock = threading.Lock()
        self.processes: List[subprocess.Popen] = []
        self.backend_proc: Optional[subprocess.Popen] = None
        self.frontend_proc: Optional[subprocess.Popen] = None

        self.cancel_event = threading.Event()
        self.queue: queue.Queue[Tuple[str, object]] = queue.Queue()

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.root.after(200, self.process_queue)
        self.root.after(1000, self.poll_processes)
        self._refresh_status_style()

        atexit.register(self._atexit_cleanup)

    def _load_branding(self) -> None:
        try:
            if LOGO_PATH.exists():
                self.logo_header_base = tk.PhotoImage(file=str(LOGO_PATH))
                header_divisor = max(1, self.logo_header_base.width() // 320)
                if header_divisor > 1:
                    self.logo_header_image = self.logo_header_base.subsample(header_divisor, header_divisor)
                else:
                    self.logo_header_image = self.logo_header_base
            icon_photo_set = False
            if APP_ICON_PATH.exists():
                self.logo_icon_base = tk.PhotoImage(file=str(APP_ICON_PATH))
                icon_divisor = max(1, self.logo_icon_base.width() // 96)
                if icon_divisor > 1:
                    self.logo_icon_image = self.logo_icon_base.subsample(icon_divisor, icon_divisor)
                else:
                    self.logo_icon_image = self.logo_icon_base
                self.root.iconphoto(False, self.logo_icon_image)
                icon_photo_set = True
            if WINDOWS and APP_ICON_BITMAP_PATH.exists():
                try:
                    self.root.iconbitmap(default=str(APP_ICON_BITMAP_PATH))
                except Exception:
                    pass
            elif not icon_photo_set and self.logo_header_image is not None:
                self.root.iconphoto(False, self.logo_header_image)
        except Exception:
            self.logo_header_base = None
            self.logo_header_image = None
            self.logo_icon_base = None
            self.logo_icon_image = None

    def _setup_theme(self) -> None:
        style = ttk.Style()
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass

        style.configure("TFrame", background=APP_BG)
        style.configure("TLabel", background=APP_BG, foreground=TEXT_PRIMARY)
        style.configure(
            "Primary.TButton",
            font=("Segoe UI Semibold", 10),
            padding=(16, 10),
            borderwidth=0,
            background=ACCENT_COLOR,
            foreground="white",
            relief="flat",
        )
        style.configure(
            "Danger.TButton",
            font=("Segoe UI Semibold", 10),
            padding=(16, 10),
            borderwidth=0,
            background=DANGER_COLOR,
            foreground="white",
            relief="flat",
        )
        style.configure(
            "Ghost.TButton",
            font=("Segoe UI", 10),
            padding=(18, 10),
            borderwidth=1,
            background="#1f2937",
            foreground=TEXT_PRIMARY,
            relief="flat",
        )

        style.map(
            "Primary.TButton",
            background=[("disabled", "#1d3a91"), ("pressed", ACCENT_COLOR_ACTIVE), ("active", ACCENT_COLOR_ACTIVE)],
            foreground=[("disabled", "#baccff")],
        )
        style.map(
            "Danger.TButton",
            background=[("disabled", "#7f1d1d"), ("pressed", "#dc2626"), ("active", "#dc2626")],
            foreground=[("disabled", "#fecaca")],
        )
        style.map(
            "Ghost.TButton",
            background=[("disabled", "#1f2937"), ("pressed", "#27324a"), ("active", "#27324a")],
            foreground=[("disabled", "#64748b")],
        )


    def _refresh_status_style(self) -> None:
        if not hasattr(self, "status_chip"):
            return
        status_text = self.status_var.get().lower()
        bg = "#334155"
        fg = TEXT_PRIMARY
        if "execucao" in status_text:
            bg, fg = SUCCESS_COLOR, "#052e16"
        elif "inicializ" in status_text:
            bg, fg = ACCENT_COLOR, "white"
        elif "erro" in status_text:
            bg, fg = DANGER_COLOR, "white"
        elif "encerr" in status_text:
            bg, fg = WARNING_COLOR, "#111827"
        elif "parado" in status_text:
            bg, fg = "#334155", TEXT_PRIMARY
        self.status_chip.configure(bg=bg, fg=fg)

    def _build_ui(self) -> None:
        main = tk.Frame(self.root, bg=APP_BG, padx=24, pady=24)
        main.pack(fill="both", expand=True)

        header = tk.Frame(main, bg=APP_BG)
        header.pack(fill="x", pady=(0, 12))

        if self.logo_header_image:
            tk.Label(header, image=self.logo_header_image, bg=APP_BG).pack(side="left")
        else:
            tk.Label(
                header,
                text="Bemol Digital Hub",
                font=("Segoe UI Semibold", 14),
                bg=APP_BG,
                fg=TEXT_PRIMARY,
            ).pack(side="left")

        title_block = tk.Frame(header, bg=APP_BG)
        title_block.pack(side="left", padx=(16, 0))

        tk.Label(
            title_block,
            text="Launcher ZVC Conciliação",
            font=("Segoe UI Semibold", 16),
            bg=APP_BG,
            fg=TEXT_PRIMARY,
        ).pack(anchor="w")

        tk.Label(
            title_block,
            text="Gerencie backend FastAPI e frontend Sinatra de forma centralizada.",
            font=("Segoe UI", 10),
            bg=APP_BG,
            fg=TEXT_SECONDARY,
        ).pack(anchor="w", pady=(2, 0))

        status_card = tk.Frame(
            main,
            bg=CARD_BG,
            highlightbackground=DIVIDER_COLOR,
            highlightthickness=1,
            bd=0,
            padx=20,
            pady=18,
        )
        status_card.pack(fill="x", pady=(4, 18))

        status_header = tk.Frame(status_card, bg=CARD_BG)
        status_header.pack(fill="x", pady=(0, 6))

        tk.Label(
            status_header,
            text="Status do ambiente",
            font=("Segoe UI Semibold", 12),
            bg=CARD_BG,
            fg=TEXT_PRIMARY,
        ).pack(side="left")

        self.status_chip = tk.Label(
            status_header,
            textvariable=self.status_var,
            font=("Segoe UI Semibold", 10),
            bg="#334155",
            fg=TEXT_PRIMARY,
            padx=12,
            pady=6,
            relief="flat",
        )
        self.status_chip.pack(side="right")

        tk.Label(
            status_card,
            text="Inicie, monitore e finalize os serviços locais de conciliação Vale Crédito vs Razão.",
            font=("Segoe UI", 9),
            bg=CARD_BG,
            fg=TEXT_SECONDARY,
            wraplength=520,
            justify="left",
        ).pack(anchor="w", pady=(4, 18))

        button_frame = tk.Frame(status_card, bg=CARD_BG)
        button_frame.pack(fill="x")

        self.start_button = ttk.Button(
            button_frame,
            text="Iniciar serviços",
            style="Primary.TButton",
            command=self.on_start,
        )
        self.start_button.pack(side="left")

        self.stop_button = ttk.Button(
            button_frame,
            text="Encerrar serviços",
            style="Danger.TButton",
            command=self.on_stop,
        )
        self.stop_button.pack(side="left", padx=(12, 0))
        self.stop_button.state(["disabled"])
        self.stop_button.config(state="disabled")

        self.open_button = ttk.Button(
            button_frame,
            text="Abrir dashboard",
            style="Ghost.TButton",
            command=self.on_open_browser,
        )
        self.open_button.pack(side="left", padx=(12, 0))
        self.open_button.state(["disabled"])
        self.open_button.config(state="disabled")

        log_card = tk.Frame(
            main,
            bg=CARD_BG,
            highlightbackground=DIVIDER_COLOR,
            highlightthickness=1,
            bd=0,
            padx=0,
            pady=0,
        )
        log_card.pack(fill="both", expand=True)

        log_header = tk.Frame(log_card, bg=CARD_BG)
        log_header.pack(fill="x", padx=20, pady=(18, 6))

        tk.Label(
            log_header,
            text="Console de eventos",
            font=("Segoe UI Semibold", 12),
            bg=CARD_BG,
            fg=TEXT_PRIMARY,
        ).pack(anchor="w")

        tk.Label(
            log_header,
            text="Acompanhe logs em tempo real para diagnosticar rapidamente qualquer situação.",
            font=("Segoe UI", 9),
            bg=CARD_BG,
            fg=TEXT_SECONDARY,
            wraplength=560,
            justify="left",
        ).pack(anchor="w", pady=(2, 0))

        log_container = tk.Frame(log_card, bg=CARD_BG)
        log_container.pack(fill="both", expand=True, padx=20, pady=(0, 20))

        self.log_text = scrolledtext.ScrolledText(
            log_container,
            width=74,
            height=14,
            state="disabled",
            wrap="word",
            font=("Cascadia Mono", 10),
            bg=PANEL_BG,
            fg=TEXT_PRIMARY,
            insertbackground=TEXT_PRIMARY,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        self.log_text.pack(fill="both", expand=True)
        self.log_text.configure(cursor="arrow")
        self.log_text.tag_configure("timestamp", foreground=TEXT_SECONDARY)
        self.log_text.tag_configure("message", foreground=TEXT_PRIMARY)
        self.log_text.tag_configure("error", foreground=DANGER_COLOR)
        self.log_text.tag_configure("success", foreground=SUCCESS_COLOR)
        self.log_text.tag_configure("warning", foreground=WARNING_COLOR)

    def run(self) -> None:
        self._append_log("Launcher pronto. Clique em Iniciar para subir os servicos.")
        self._update_buttons()
        self.root.mainloop()

    # --- Eventos de UI -------------------------------------------------

    def on_start(self) -> None:
        if self.starting or self.running or self.stop_in_progress:
            return
        self.cancel_event.clear()
        self.browser_opened = False
        self.starting = True
        self.status_var.set("Inicializando...")
        self._refresh_status_style()
        self._append_log("Inicializando servicos...")
        self._update_buttons()
        threading.Thread(target=self._start_services_thread, daemon=True).start()

    def on_stop(self) -> None:
        if self.stop_in_progress or (not self.running and not self.starting):
            return
        self.cancel_event.set()
        self.stop_in_progress = True
        self.status_var.set("Encerrando...")
        self._refresh_status_style()
        self._append_log("Solicitando encerramento dos servicos...")
        self._update_buttons()
        threading.Thread(target=self._stop_services_thread, daemon=True).start()

    def on_open_browser(self) -> None:
        webbrowser.open(BROWSER_URL, new=2, autoraise=True)
        self.browser_opened = True
        self._append_log(f"Navegador aberto em {BROWSER_URL}")

    def on_close(self) -> None:
        if self.running or self.starting or self.stop_in_progress:
            if not messagebox.askokcancel("Encerrar", "Os servicos estao ativos. Deseja finalizar e sair?"):
                return
            self.cancel_event.set()
            self._append_log("Encerrando servicos antes de sair...")
            self._terminate_all()
        self.root.destroy()

    # --- Threads -------------------------------------------------------

    def _start_services_thread(self) -> None:
        success = False
        try:
            processes = launch_services(self._queue_log, self.cancel_event)
            if self.cancel_event.is_set():
                raise RuntimeError("Inicializacao cancelada pelo usuario.")

            with self.process_lock:
                self.processes = processes
                # Ordem garantida: backend primeiro, frontend depois.
                self.backend_proc = processes[0]
                self.frontend_proc = processes[1]

            self.queue.put(("set_running", True))
            self.queue.put(("status", "Em execucao"))
            self.queue.put(("log", "Servicos em execucao."))

            if not self.browser_opened:
                webbrowser.open(BROWSER_URL, new=2, autoraise=True)
                self.browser_opened = True
                self.queue.put(("log", f"Navegador aberto em {BROWSER_URL}"))

            success = True
        except RuntimeError as exc:
            if "cancelada" in str(exc).lower():
                self.queue.put(("log", "Inicializacao cancelada pelo usuario."))
                self.queue.put(("status", "Parado"))
            else:
                self.queue.put(("error", str(exc)))
        except Exception as exc:
            self.queue.put(("error", str(exc)))
        finally:
            self.queue.put(("set_starting", False))
            if not success:
                with self.process_lock:
                    self.processes = []
                    self.backend_proc = None
                    self.frontend_proc = None

    def _stop_services_thread(self) -> None:
        self.queue.put(("log", "Encerrando servicos..."))
        self.queue.put(("status", "Encerrando..."))
        self._terminate_all()
        self.queue.put(("log", "Servicos encerrados."))
        self.queue.put(("status", "Parado"))
        self.queue.put(("set_running", False))
        self.queue.put(("set_starting", False))
        self.queue.put(("set_stop_in_progress", False))
        self.queue.put(("set_browser_opened", False))

    # --- Utilitarios ---------------------------------------------------

    def _terminate_all(self) -> None:
        with self.process_lock:
            processes = list(self.processes)
            self.processes = []
            self.backend_proc = None
            self.frontend_proc = None
        terminate_processes(processes, timeout=5.0)

    def _append_log(self, message: str) -> None:
        timestamp = time.strftime("%H:%M:%S")
        self.log_text.configure(state="normal")
        self.log_text.insert("end", f"[{timestamp}] ", "timestamp")
        message_lower = message.lower()
        tag = "message"
        if "erro" in message_lower or "error" in message_lower:
            tag = "error"
        elif "iniciado" in message_lower or "disponivel" in message_lower or "execucao" in message_lower:
            tag = "success"
        elif "encerr" in message_lower or "cancel" in message_lower:
            tag = "warning"
        self.log_text.insert("end", f"{message}\n", tag)
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def _queue_log(self, message: str) -> None:
        self.queue.put(("log", message))

    def process_queue(self) -> None:
        updated = False
        while True:
            try:
                kind, payload = self.queue.get_nowait()
            except queue.Empty:
                break
            updated = True
            if kind == "log":
                self._append_log(str(payload))
            elif kind == "status":
                self.status_var.set(str(payload))
                self._refresh_status_style()
            elif kind == "error":
                self._append_log(f"ERRO: {payload}")
                messagebox.showerror("Launcher", str(payload))
                self.status_var.set("Erro")
                self._refresh_status_style()
            elif kind == "set_running":
                self.running = bool(payload)
            elif kind == "set_starting":
                self.starting = bool(payload)
            elif kind == "set_stop_in_progress":
                self.stop_in_progress = bool(payload)
            elif kind == "set_browser_opened":
                self.browser_opened = bool(payload)
        if updated:
            self._update_buttons()
        self.root.after(200, self.process_queue)

    def _update_buttons(self) -> None:
        if self.starting or self.running or self.stop_in_progress:
            self.start_button.config(state="disabled")
        else:
            self.start_button.config(state="normal")

        if (self.running or self.starting) and not self.stop_in_progress:
            self.stop_button.config(state="normal")
        else:
            self.stop_button.config(state="disabled")

        if self.running or self.starting:
            self.open_button.config(state="normal")
        else:
            self.open_button.config(state="disabled")

    def poll_processes(self) -> None:
        with self.process_lock:
            processes = list(self.processes)
            backend_proc = self.backend_proc
            frontend_proc = self.frontend_proc

        if self.running and not self.stop_in_progress:
            for proc in processes:
                code = proc.poll()
                if code is not None:
                    name = "Backend" if proc is backend_proc else "Frontend"
                    self.queue.put(("log", f"{name} finalizado com codigo {code}."))
                    self.cancel_event.set()
                    self.stop_in_progress = True
                    self.queue.put(("set_stop_in_progress", True))
                    threading.Thread(target=self._stop_services_thread, daemon=True).start()
                    break

        self.root.after(1000, self.poll_processes)

    def _atexit_cleanup(self) -> None:
        self._terminate_all()


def run_gui() -> None:
    app = LauncherApp()
    app.run()


def run_headless() -> None:
    print("Launcher em modo console. Pressione Ctrl+C para encerrar.")

    def console_log(message: str) -> None:
        print(message)

    cancel_event = threading.Event()
    processes = launch_services(console_log, cancel_event)
    atexit.register(terminate_processes, processes)

    try:
        print("Servicos em execucao. Aguardando... (Ctrl+C encerra)")
        while True:
            codes = [proc.poll() for proc in processes]
            if any(code is not None for code in codes):
                raise RuntimeError(f"Servico finalizado inesperadamente: {codes}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nEncerrando por solicitacao do usuario...")
    finally:
        terminate_processes(processes, timeout=5.0)


if __name__ == "__main__":
    if "--no-gui" in sys.argv:
        run_headless()
    else:
        run_gui()
