from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Local mode remains compatible with existing demos; configure a key for shared use.
    iip_env: str = "local"
    api_key: str = Field(default="", repr=False)
    api_auth_mode: str = "legacy"
    jwt_issuer: str = ""
    jwt_audience: str = ""
    jwt_jwks_file: str = ""
    database_tls_ca: str = ""
    database_initialize_schema: bool = True
    rabbit_declare_topology: bool = True
    rabbit_tls_ca: str = ""
    api_max_body_bytes: int = Field(default=2_000_000, ge=1024, le=10_000_000)
    api_requests_per_minute: int = Field(default=0, ge=0)
    database_url: str = "postgresql+asyncpg://localhost:5432/issue_intelligence"
    mlflow_tracking_uri: str = "http://mlflow:5000"
    mlflow_model_name: str = "issue-priority-classifier"
    mlflow_model_alias: str = "champion"

    rabbit_url: str = "amqp://guest:guest@localhost:5672/"
    rabbit_queue: str = "issue.inference.tasks"
    rabbit_dlq: str = "issue.inference.dlq"
    rabbit_dlx: str = "issue.inference.dead"
    rabbit_dlq_routing_key: str = "failed"
    rabbit_max_length: int = Field(default=20, gt=0)
    enable_backpressure: bool = True
    publisher_confirm_timeout: float = Field(default=2.0, gt=0, allow_inf_nan=False)
    api_operation_timeout_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    api_publish_slots: int = Field(default=4, gt=0)
    api_retry_after_seconds: int = Field(default=0, ge=0)
    worker_concurrency: int = Field(default=2, gt=0)
    worker_prefetch_count: int = Field(default=2, ge=0)
    inference_delay_seconds: float = Field(default=0.5, ge=0, allow_inf_nan=False)
    worker_max_attempts: int = Field(default=3, gt=0)
    worker_retry_delay_seconds: float = Field(default=0.25, gt=0, allow_inf_nan=False)
    worker_graceful_timeout: float = Field(default=60.0, gt=0, allow_inf_nan=False)
    worker_health_port: int = Field(default=8081, ge=1, le=65535)
    batch_backoff_min_seconds: float = Field(default=0.05, gt=0, allow_inf_nan=False)
    batch_backoff_max_seconds: float = Field(default=1.0, gt=0, allow_inf_nan=False)

    worker_claim_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    worker_heartbeat_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    publication_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    publication_reconcile_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_intervals(self):
        if self.rabbit_tls_ca and not self.rabbit_url.startswith("amqps://"):
            raise ValueError("Rabbit TLS requires amqps URL")
        if self.api_operation_timeout_seconds <= self.publisher_confirm_timeout:
            raise ValueError("API timeout must exceed publisher confirm timeout")
        if self.worker_claim_timeout_seconds <= 2 * self.worker_heartbeat_seconds:
            raise ValueError("claim timeout must exceed two heartbeat intervals")
        if self.batch_backoff_max_seconds < self.batch_backoff_min_seconds:
            raise ValueError("batch backoff maximum must not be below minimum")
        if self.publication_timeout_seconds <= self.publisher_confirm_timeout:
            raise ValueError(
                "publication timeout must exceed publisher confirm timeout"
            )
        return self

    def validate_api_security(self):
        if self.api_auth_mode not in {"legacy", "oidc"}:
            raise ValueError("Invalid API_AUTH_MODE")
        if self.api_auth_mode == "oidc":
            if not (
                self.jwt_issuer.startswith("https://")
                and self.jwt_audience
                and self.jwt_jwks_file
            ):
                raise ValueError(
                    "OIDC requires HTTPS issuer, audience and trusted JWKS file"
                )
            from issue_intelligence_platform.core.identity import load_keys

            load_keys(self.jwt_jwks_file)
        if self.iip_env.lower() in {"prod", "production"}:
            if self.api_requests_per_minute < 1 or (
                self.api_auth_mode == "legacy" and len(self.api_key) < 32
            ):
                raise ValueError("Production requires authentication and rate limit")

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


settings = Settings()
