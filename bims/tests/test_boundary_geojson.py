from django.urls import reverse
from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient


class TestBoundaryGeojson(FastTenantTestCase):

    def setUp(self):
        self.client = TenantClient(self.tenant)
        self.url = reverse('boundary-geojson')

    def test_missing_or_empty_ids_returns_no_features(self):
        for params in [{}, {'ids': ''}, {'ids': '[]'}]:
            response = self.client.get(self.url, params)
            self.assertEqual(response.status_code, 200, params)
            self.assertEqual(response.json()['features'], [], params)

    def test_invalid_ids_returns_bad_request(self):
        for ids in ['abc', '[1,', '1', '["a"]', '[null]', '[Infinity]']:
            response = self.client.get(self.url, {'ids': ids})
            self.assertEqual(response.status_code, 400, ids)
