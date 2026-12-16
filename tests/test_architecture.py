import ast
import importlib
from pathlib import Path

import pytest

STRATEGY_ROOT = Path(__file__).resolve().parent.parent / "src" / "modules" / "strategy"


def _collect_imports(directory: Path) -> list[tuple[Path, str]]:
    imports: list[tuple[Path, str]] = []
    for py_file in sorted(directory.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imports.append((py_file, alias.name))
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                if node.level > 0:
                    imports.append((py_file, f"{'.' * node.level}{module}"))
                else:
                    imports.append((py_file, module))
    return imports


def _is_forbidden(imported_module: str, forbidden_prefixes: tuple[str, ...]) -> bool:
    for prefix in forbidden_prefixes:
        if imported_module == prefix or imported_module.startswith(f"{prefix}."):
            return True
    return False


def test_core_layer_has_no_forbidden_dependencies() -> None:
    forbidden = (
        "src.config",
        "confluent_kafka",
        "fastapi",
        "pydantic",
        "json",
        "os",
        "src.modules.strategy.application",
        "src.modules.strategy.adapters",
        "..",
    )
    for py_file, module in _collect_imports(STRATEGY_ROOT / "core"):
        assert not _is_forbidden(module, forbidden), (
            f"Запрещённый импорт {module!r} в core-слое: {py_file}"
        )


def test_application_layer_has_no_forbidden_dependencies() -> None:
    forbidden = (
        "src.config",
        "confluent_kafka",
        "fastapi",
        "pydantic",
        "src.modules.strategy.adapters",
    )
    for py_file, module in _collect_imports(STRATEGY_ROOT / "application"):
        assert not _is_forbidden(module, forbidden), (
            f"Запрещённый импорт {module!r} в application-слое: {py_file}"
        )


def test_main_module_imports_without_env_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for env_var in (
        "KAFKA_USERNAME",
        "KAFKA_PASSWORD",
        "ACCOUNT_SECRET_KEY",
        "ACCOUNT_ID",
        "ACCOUNT_NAME",
        "GROUP_ID",
        "STRATEGY_ID",
        "SERVICE_NAME",
        "KAFKA_GROUP_ID",
        "CANDLE_TOPIC",
    ):
        monkeypatch.delenv(env_var, raising=False)

    main_module = importlib.import_module("src.main")
    importlib.reload(main_module)
    app = main_module.create_app(start_worker=False)

    assert "/health" in app.openapi()["paths"]
