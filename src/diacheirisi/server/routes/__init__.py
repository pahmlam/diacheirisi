"""FastAPI v1 route modules mounted under /api/v1."""

from fastapi import APIRouter

from diacheirisi.server.routes.alerts_supervisor import router as alerts_supervisor_router
from diacheirisi.server.routes.analytics import router as analytics_router
from diacheirisi.server.routes.approvals import router as approvals_router
from diacheirisi.server.routes.auth_health import router as auth_health_router
from diacheirisi.server.routes.backup_retention import router as backup_retention_router
from diacheirisi.server.routes.control_settings import router as control_settings_router
from diacheirisi.server.routes.gates_candidates import router as gates_candidates_router
from diacheirisi.server.routes.messages_handoffs import router as messages_handoffs_router
from diacheirisi.server.routes.plans_templates import router as plans_templates_router
from diacheirisi.server.routes.projects import router as projects_router
from diacheirisi.server.routes.tasks_attempts import router as tasks_attempts_router
from diacheirisi.server.routes.usage_events import router as usage_events_router
from diacheirisi.server.routes.workflows_runs import router as workflows_runs_router


def build_api_v1_router() -> APIRouter:
    """Assemble all /api/v1 routers into a single mounted APIRouter."""
    router = APIRouter(prefix="/api/v1")
    router.include_router(auth_health_router)
    router.include_router(projects_router)
    router.include_router(tasks_attempts_router)
    router.include_router(approvals_router)
    router.include_router(usage_events_router)
    router.include_router(control_settings_router)
    router.include_router(plans_templates_router)
    router.include_router(messages_handoffs_router)
    router.include_router(workflows_runs_router)
    router.include_router(gates_candidates_router)
    router.include_router(alerts_supervisor_router)
    router.include_router(analytics_router)
    router.include_router(backup_retention_router)
    return router
