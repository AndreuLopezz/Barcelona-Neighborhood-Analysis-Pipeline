import os
import subprocess
import sys
from pathlib import Path


ASCII_BASE = Path.home() / ".codex" / "memories"
ASCII_REPO = ASCII_BASE / "practica1_repo"
ASCII_VENV = ASCII_BASE / "practica1_venv"
ASCII_SPARK = ASCII_BASE / "pyspark_home"


def resolve_python():
    venv_python = Path(".venv") / "Scripts" / "python.exe"
    if venv_python.exists():
        return venv_python.resolve()
    return Path(sys.executable).resolve()


def normalize_java_home(env):
    java_home = env.get("JAVA_HOME")
    if not java_home:
        return

    java_path = Path(java_home)
    if java_path.name.lower() == "java.exe":
        env["JAVA_HOME"] = str(java_path.parent.parent)
    elif java_path.name.lower() == "bin":
        env["JAVA_HOME"] = str(java_path.parent)


def ensure_junction(link: Path, target: Path):
    if link.exists():
        return
    link.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def prepare_spark_env(python_exec: Path):
    env = os.environ.copy()
    normalize_java_home(env)

    repo_root = Path(__file__).resolve().parent
    pyspark_home = repo_root / ".venv" / "Lib" / "site-packages" / "pyspark"
    ensure_junction(ASCII_REPO, repo_root)
    ensure_junction(ASCII_VENV, python_exec.parent.parent)
    ensure_junction(ASCII_SPARK, pyspark_home)

    ascii_python = ASCII_VENV / "Scripts" / "python.exe"
    env["SPARK_HOME"] = str(ASCII_SPARK)
    env["PYSPARK_PYTHON"] = str(ascii_python)
    env["PYSPARK_DRIVER_PYTHON"] = str(ascii_python)
    return env


def run_python_stage(python_exec: Path, stage: str):
    return subprocess.run([str(python_exec), stage], check=False).returncode


def run_filtered(command, env=None, cwd=None):
    process = subprocess.Popen(
        command,
        env=env,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    for line in process.stdout:
        if " INFO " in line:
            continue
        print(line, end="")

    return process.wait()


def run_spark_stage(env, stage: str):
    spark_submit = ASCII_SPARK / "bin" / "spark-submit.cmd"
    ascii_stage = ASCII_REPO / stage
    command = [
        str(spark_submit),
        "--conf",
        "spark.ui.showConsoleProgress=false",
        str(ascii_stage),
    ]
    return run_filtered(command, env=env, cwd=ASCII_REPO)


def run_pipeline():
    python_exec = resolve_python()
    spark_env = prepare_spark_env(python_exec)
    stages = [
        ("python", "src/data_collector.py"),
        ("spark", "src/formatting.py"),
        ("spark", "src/trusted.py"),
        ("python", "src/exploitation.py"),
    ]

    for stage_type, stage in stages:
        print(f"\n{'=' * 50}")
        print(f"Running: {stage}")
        print("=" * 50)

        if stage_type == "spark":
            result = run_spark_stage(spark_env, stage)
        else:
            result = run_python_stage(python_exec, stage)

        if result != 0:
            print(f"Error in {stage}. Parant pipeline.")
            sys.exit(1)

    print(f"\n{'=' * 50}")
    print("Pipeline executat correctament")
    print("=" * 50)


if __name__ == "__main__":
    run_pipeline()
