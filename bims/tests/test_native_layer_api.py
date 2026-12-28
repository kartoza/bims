import uuid

from cloud_native_gis.models import Layer, LayerType
from cloud_native_gis.models.layer import LayerAttributes
from cloud_native_gis.models.style import Style
from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient

from bims.tests.model_factories import UserF


class TestNativeLayerApi(FastTenantTestCase):

    def setUp(self):
        self.client = TenantClient(self.tenant)
        self.user = UserF.create(id=1000)
        self.layer = Layer.objects.create(
            name='Rivers', unique_id=uuid.uuid4(),
            layer_type=LayerType.VECTOR_TILE, created_by=self.user)

    def _names(self, params):
        response = self.client.get('/api/layer/', params)
        self.assertEqual(response.status_code, 200, params)
        data = response.json()
        layers = data['results'] if isinstance(data, dict) else data
        return [layer['name'] for layer in layers]

    def test_related_fields_cannot_be_queried(self):
        for params in (
            {'created_by__password__startswith': 'not-the-password'},
            {'created_by__email': 'nobody@example.com'},
        ):
            self.assertEqual(self._names(params), ['Rivers'], params)

    def test_unknown_params_are_ignored(self):
        self.assertEqual(self._names({'format': 'json'}), ['Rivers'])

    def test_allowed_filter(self):
        self.assertEqual(self._names({'name__icontains': 'riv'}), ['Rivers'])
        self.assertEqual(self._names({'name': 'Dams'}), [])

    def test_only_superuser_can_change_styles(self):
        style = Style.objects.create(name='s', style={'layers': []})
        self.layer.styles.add(style)
        url = f'/api/layer/{self.layer.id}/style/{style.id}/'
        data = {
            'isDefault': True, 'saveAs': False, 'name': 'changed',
            'style': {'layers': []},
        }

        def put():
            return self.client.put(
                url, data, content_type='application/json')

        self.assertIn(put().status_code, [401, 403])
        self.client.force_login(self.user)
        self.assertEqual(put().status_code, 403)
        style.refresh_from_db()
        self.assertEqual(style.name, 's')

        self.client.force_login(
            UserF.create(id=1001, is_superuser=True))
        self.assertEqual(put().status_code, 200)
        style.refresh_from_db()
        self.assertEqual(style.name, 'changed')

    def test_context_rejects_sql_in_params(self):
        LayerAttributes.objects.create(
            layer=self.layer, attribute_name='name',
            attribute_type='str', attribute_order=0)
        self.client.force_login(self.user)
        params = {
            'key': str(self.layer.unique_id), 'x': '1', 'y': '1',
            'registry': 'native',
        }

        for bad in (
            {'srid': '4326) --'},
            {'attr': 'name" FROM auth_user --'},
        ):
            response = self.client.get('/api/context/', {**params, **bad})
            self.assertEqual(response.status_code, 400, bad)
