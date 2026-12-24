import ast
from importlib.util import resolve_name
from pathlib import Path

APP_DIR = Path(__file__).resolve().parents[2] / "app"
ALLOWED = {
    "routes": {"schemas", "services", "core"},
    "schemas": {"core"},
    "services": {"schemas", "repositories", "core"},
    "repositories": {"db", "core"},
    "db": {"core"},
    "core": set(),
}


def find_violations(source: str, package: str) -> list[tuple[int, str]]:
    """返回违规导入的行号和目标层。"""
    layer = package.split(".")[1] if package != "app" else "app"
    allowed = ALLOWED.get(layer, set()) | {layer}
    violations = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            # 先还原相对路径，再处理 from app import db 这样的写法。
            base = resolve_name("." * node.level + (node.module or ""), package)
            modules = [f"{base}.{alias.name}" for alias in node.names]
        else:
            continue

        for module in modules:
            if module.startswith("app."):
                target = module.split(".")[1]
                if target not in allowed:
                    violations.append((node.lineno, target))
    return violations


def test_layer_dependencies():
    errors = []
    for path in APP_DIR.rglob("*.py"):
        if path == APP_DIR / "main.py":
            continue
        relative = path.relative_to(APP_DIR.parent)
        package = ".".join(relative.parent.parts)
        for line, target in find_violations(path.read_text(encoding="utf-8"), package):
            errors.append(f"{relative}:{line} 禁止导入 {target} 层")
    assert not errors, "\n".join(errors)


def test_detects_forbidden_imports():
    source = """import app.db
from app import repositories
from ..db import session
from .. import repositories
from . import health
from app.services import health_service
"""
    assert find_violations(source, "app.routes") == [
        (1, "db"),
        (2, "repositories"),
        (3, "db"),
        (4, "repositories"),
    ]
