from django.core.management.commands.migrate import Command as MigrateCommand


class SyncdbMigrateCommand(MigrateCommand):
    """Create the tables of tenant schemas when migrations are disabled.

    django-tenants migrates new tenants without run_syncdb, which would leave
    their schemas empty and make every query fall through to public.
    """

    def handle(self, *args, **options):
        options['run_syncdb'] = True
        return super().handle(*args, **options)
