from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient
from preferences import preferences

from bims.models.download_request import (
    STAFF_APPROVAL_RESOURCE_NAMES,
    DownloadRequest,
    DownloadRequestPurpose,
)
from bims.tests.model_factories import UserF


class TestDownloadEndpointAccess(FastTenantTestCase):

    def setUp(self):
        self.client = TenantClient(self.tenant)
        self.user = UserF.create()
        self.client.force_login(self.user)

    def _request(self, resource_name, **kwargs):
        values = {
            'requester': self.user,
            'resource_type': DownloadRequest.CSV,
            'resource_name': resource_name,
        }
        values.update(kwargs)
        return DownloadRequest.objects.create(**values)

    def _calls(self):
        """Each gated endpoint and the resource name it serves."""
        def get(url):
            return lambda pk: self.client.get(
                url, {'downloadRequestId': pk, 'siteId': 1})

        return [
            ('Occurrence Data', get('/api/csv-download/')),
            ('GBIF ids', get('/api/gbif-ids/download/')),
            ('Species List', get('/api/spatial-dashboard/species-download/')),
            ('Checklist', lambda pk: self.client.post(
                '/api/checklist/download/', {'downloadRequestId': pk})),
            (None, get('/sass/download-sass-data-site/')),
            (None, get('/sass/download-sass-summary-data/')),
            (None, get('/sass/download-sass-taxon-data/')),
        ]

    def test_refuses_request_of_another_user(self):
        for resource_name, call in self._calls():
            download_request = self._request(
                resource_name or 'SASS data', requester=UserF.create())

            self.assertEqual(
                call(download_request.id).status_code, 404, resource_name)

    def test_refuses_approval_of_another_resource(self):
        download_request = self._request('Citation List', approved=True)

        for resource_name, call in self._calls():
            if resource_name:
                self.assertEqual(
                    call(download_request.id).status_code, 404, resource_name)

    def test_taxa_list_refuses_request_of_another_user(self):
        download_request = self._request('Taxa List', requester=UserF.create())

        response = self.client.get('/download-taxa-list/', {
            'taxonGroup': self._taxon_group_id(),
            'downloadRequestId': download_request.id,
        })

        self.assertEqual(response.status_code, 404)

    def _taxon_group_id(self):
        from bims.tests.model_factories import TaxonGroupF
        return TaxonGroupF.create().id

    def test_client_cannot_auto_approve_staff_approval_resources(self):
        setting = preferences.SiteSetting
        setting.enable_download_request_approval = True
        setting.save()
        purpose = DownloadRequestPurpose.objects.create(name='test', order=1)

        for resource_name in STAFF_APPROVAL_RESOURCE_NAMES:
            response = self.client.post('/api/download-request/', {
                'resource_name': resource_name,
                'resource_type': 'PDF',
                'purpose': purpose.id,
                'auto_approved': 'True',
            })

            download_request = DownloadRequest.objects.get(
                id=response.json()['download_request_id'])
            self.assertFalse(download_request.approved, resource_name)
