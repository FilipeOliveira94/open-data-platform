"""Read-only accounts of ``pipeline-oncall-agent`` (ODP-218, ODP-252).

One account per service, each with its own password, made by one command on the
running stack of this checkout (docs/architecture/oncall-access.md)::

    python -m open_data_platform.oncall_access                    (make oncall-access)
    python -m open_data_platform.oncall_access --rotate minio
    python -m open_data_platform.oncall_access --remove postgres

It runs ``docker compose ps`` and ``docker compose exec``, and for Trino one
``docker compose run --rm`` of ``trino-auth-init``. It starts, stops and removes
no service. Never give its Make target ``stack-names`` or ``trino-auth`` as a
prerequisite: they remove stopped containers of other projects. A password
reaches a container through standard input only, and Trino gets its PBKDF2 entry.
"""
