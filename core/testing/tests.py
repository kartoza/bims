from django.db import connection
from django_tenants.test.cases import FastTenantTestCase

from bims.models import LocationSite


class TenantSchemaTest(FastTenantTestCase):

    def test_tenant_has_its_own_tables(self):
        table = LocationSite._meta.db_table
        with connection.cursor() as cursor:
            cursor.execute(
                'SELECT to_regclass(%s)',
                [f'{self.tenant.schema_name}.{table}'])
            self.assertIsNotNone(cursor.fetchone()[0])
