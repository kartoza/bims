# -*- coding: utf-8 -*-
"""Settings for running the tests on the host, e.g. from an IDE, while the
services run in docker-compose.dev.yml.

Use with: --settings=core.settings.test_host
"""
from .dev_host import *  # noqa
from .test import *  # noqa
from .dev_host import (  # noqa
    CELERY_BROKER_URL,
    GEOSERVER_LOCATION,
    GEOSERVER_PUBLIC_LOCATION,
)
