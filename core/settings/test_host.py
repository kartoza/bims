# -*- coding: utf-8 -*-
"""Settings for running the tests on the host, e.g. from an IDE, while the
services run in docker-compose.dev.yml.

Use with: --settings=core.settings.test_host
"""
import atexit
import shutil
import tempfile

from .dev_host import *  # noqa
from .test import *  # noqa
from .dev_host import (  # noqa
    CELERY_BROKER_URL,
    GEOSERVER_LOCATION,
    GEOSERVER_PUBLIC_LOCATION,
)

# The containers write to the shared media directory as other users, and tests
# should not leave files there.
MEDIA_ROOT = tempfile.mkdtemp(prefix='bims-test-media-')
atexit.register(shutil.rmtree, MEDIA_ROOT, ignore_errors=True)
