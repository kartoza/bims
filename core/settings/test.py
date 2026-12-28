from .dev_docker import *  # noqa

# http://hustoknow.blogspot.com/2011/02/setting-up-django-nose-on-hudson.html
PIPELINE['PIPELINE_ENABLED'] = False
NOSE_ARGS = (
    '--with-coverage',
    '--cover-erase',
    '--cover-html',
    '--cover-html-dir=xmlrunner/html',
    '--cover-inclusive',
    # '--cover-package=django_app',
    '--nocapture',
    '--nologcapture'
)

EMAIL_BACKEND = 'django.core.mail.backends.filebased.EmailBackend'
# change this to a proper location
EMAIL_FILE_PATH = '/tmp/'

LOGGING = {
    # internal dictConfig version - DON'T CHANGE
    'version': 1,
    'disable_existing_loggers': True,
    'handlers': {
        'nullhandler': {
            'class': 'logging.NullHandler',
        },
    },
    # default root logger
    'root': {
        'level': 'DEBUG',
        'handlers': ['nullhandler'],
    }
}

# Run tasks inline, so tests never queue work for a real worker.
CELERY_TASK_ALWAYS_EAGER = True


class DisableMigrations:
    """Make every app build its tables straight from the models."""

    def __contains__(self, app_label):
        return True

    def __getitem__(self, app_label):
        return None


# Set TEST_WITH_MIGRATIONS=True to run the real migrations instead.
# Do not combine --keepdb with disabled migrations: existing tables would not
# pick up model changes.
TEST_WITH_MIGRATIONS = ast.literal_eval(
    os.environ.get('TEST_WITH_MIGRATIONS', 'False'))
if not TEST_WITH_MIGRATIONS:
    MIGRATION_MODULES = DisableMigrations()
    TENANT_BASE_MIGRATE_COMMAND = 'core.testing.migrate.SyncdbMigrateCommand'
    DATABASES['default']['TEST'] = {'NAME': 'gis_test_no_migrations'}
