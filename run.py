"""Cross-platform unified launcher for Industry Radar.

CLI usage (non-interactive):
  python -B run.py              # Local offline build using .env / ./data/
  python -B run.py --online     # Local online incremental refresh + rebuild
  python -B run.py --demo       # Isolated synthetic demo (IRA_DEMO_MODE=1 -> demo/data_demo/)
  python -B run.py --open       # Open built dashboard in default browser afterwards
  python -B run.py --skip-tests # Skip unit tests during rebuild
  python -B run.py --menu       # Open interactive UTF-8 menu (used by the Windows .cmd launcher)

Contains zero business logic; delegates execution to `ira.refresh` / `unittest`.
"""
from __future__ import annotations

import os
import subprocess
import sys
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def _resolve_dist_dir(demo_mode: bool, env: dict[str, str]) -> Path:
    if demo_mode or env.get("IRA_DEMO_MODE") == "1":
        return ROOT / "demo" / "dist_demo"
    dist_override = env.get("IRA_DIST_DIR", "").strip()
    if dist_override:
        p = Path(dist_override).expanduser()
        return p if p.is_absolute() else (ROOT / p).resolve()
    return ROOT / "dist"


def _open_path(target: Path) -> int:
    if not target.exists():
        print(f"未找到文件：{target}")
        print("请先执行一次构建（菜单 [2] 或 [4]）。")
        return 1
    if target.suffix.lower() in (".html", ".htm"):
        webbrowser.open(target.resolve().as_uri())
    elif os.name == "nt":
        os.startfile(str(target))
    else:
        webbrowser.open(target.resolve().as_uri())
    print(f"已打开：{target}")
    return 0


def _run_refresh(forward_args: list[str], open_browser: bool = False) -> int:
    demo_mode = "--demo" in forward_args
    env = dict(os.environ)
    if demo_mode:
        env["IRA_DEMO_MODE"] = "1"
    cmd = [sys.executable, "-B", "-X", "utf8", "-m", "ira.refresh", *forward_args]
    try:
        rc = subprocess.run(cmd, cwd=str(ROOT), env=env).returncode
    except KeyboardInterrupt:
        print("\n已中断。")
        return 130
    if rc == 0 and open_browser:
        return _open_path(_resolve_dist_dir(demo_mode, env) / "index.html")
    return rc


def _run_tests() -> int:
    cmd = [sys.executable, "-B", "-X", "utf8", "-m", "unittest", "tests/test_core.py", "-v"]
    try:
        return subprocess.run(cmd, cwd=str(ROOT)).returncode
    except KeyboardInterrupt:
        print("\n已中断。")
        return 130


def _clear_screen() -> None:
    if os.name == "nt":
        os.system("cls")


def interactive_menu() -> int:
    while True:
        _clear_screen()
        print("================================================================")
        print("  Industry Radar · 本地行业研究工具箱（只读，不连账户）")
        print("================================================================")
        print()
        print("  [1] 打开本地研究工作台（离线浏览 dist/index.html）")
        print("  [2] 离线重建本地数据并打开（读取 .env / data/）")
        print("  [3] 在线增量更新 + 重建并打开（--online）")
        print("  [4] 生成并打开纯合成演示 Demo（隔离 demo/data_demo/，不碰真实库）")
        print("  [5] 打开最新 Markdown 研究速览（dist/brief_latest.md）")
        print("  [6] 运行全部离线单元测试（tests/test_core.py）")
        print("  [0] 退出")
        print()
        try:
            choice = input("请选择编号 [0-6] 后按回车: ").strip()
        except (EOFError, KeyboardInterrupt):
            return 0
        if choice == "0":
            return 0
        if choice == "1":
            rc, loop_back = _open_path(_resolve_dist_dir(False, dict(os.environ)) / "index.html"), False
        elif choice == "2":
            rc, loop_back = _run_refresh([], open_browser=True), True
        elif choice == "3":
            rc, loop_back = _run_refresh(["--online"], open_browser=True), True
        elif choice == "4":
            rc, loop_back = _run_refresh(["--demo"], open_browser=True), True
        elif choice == "5":
            rc, loop_back = _open_path(_resolve_dist_dir(False, dict(os.environ)) / "brief_latest.md"), True
        elif choice == "6":
            rc, loop_back = _run_tests(), True
        else:
            print("无效选择，请重新输入。")
            try:
                input("按回车继续...")
            except (EOFError, KeyboardInterrupt):
                return 0
            continue

        if not loop_back:
            if rc != 0:
                print(f"\n退出码：{rc}")
                try:
                    input("按回车关闭...")
                except (EOFError, KeyboardInterrupt):
                    pass
            return rc
        if rc != 0:
            print(f"\n命令执行结束，退出码：{rc}")
        try:
            input("\n按回车返回菜单...")
        except (EOFError, KeyboardInterrupt):
            return 0


def main(argv: list[str] | None = None) -> int:
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--menu" in raw_args:
        return interactive_menu()
    open_browser = "--open" in raw_args
    forward_args = [a for a in raw_args if a != "--open"]
    return _run_refresh(forward_args, open_browser=open_browser)


if __name__ == "__main__":
    raise SystemExit(main())
