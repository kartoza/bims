from unittest import mock

from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient
from preferences import preferences

from bims.models.download_request import (
    DownloadRequest,
    DownloadRequestPurpose,
)
from bims.tests.model_factories import UserF

URL = '/api/chemical-record/download/'


@mock.patch('bims.tasks.chemical_record.download_chemical_data_to_csv.delay')
class TestChemicalRecordDownload(FastTenantTestCase):

    def setUp(self):
        self.client = TenantClient(self.tenant)
        self.user = UserF.create()
        self.client.force_login(self.user)

    def _set_approval(self, enabled):
        setting = preferences.SiteSetting
        setting.enable_download_request_approval = enabled
        setting.save()

    def _request(self, **kwargs):
        values = {
            'requester': self.user,
            'resource_type': DownloadRequest.CSV,
            'resource_name': 'Physico-chemical Data',
        }
        values.update(kwargs)
        return DownloadRequest.objects.create(**values)

    def _download(self, download_request):
        return self.client.get(
            URL, {'siteId': 1, 'downloadRequestId': download_request.id})

    def test_keeps_request_pending_when_approval_enabled(self, mock_task):
        self._set_approval(True)
        download_request = self._request()

        self.assertEqual(self._download(download_request).status_code, 200)

        download_request.refresh_from_db()
        self.assertFalse(download_request.approved)
        mock_task.assert_called_once()

    def test_approves_when_approval_disabled(self, mock_task):
        self._set_approval(False)
        download_request = self._request()

        self._download(download_request)

        download_request.refresh_from_db()
        self.assertTrue(download_request.approved)

    def test_refuses_other_requests(self, mock_task):
        self._set_approval(False)
        refused = [
            (self._request(requester=UserF.create()), 404),
            (self._request(resource_name='Occurrence Data'), 404),
            (self._request(resource_type=DownloadRequest.CHART), 404),
            (self._request(rejected=True), 404),
        ]

        for download_request, status_code in refused:
            response = self._download(download_request)
            self.assertEqual(response.status_code, status_code)
            download_request.refresh_from_db()
            self.assertFalse(download_request.approved)
        mock_task.assert_not_called()

    def test_refuses_anonymous(self, mock_task):
        download_request = self._request()
        self.client.logout()

        self.assertEqual(self._download(download_request).status_code, 401)
        mock_task.assert_not_called()

    def test_client_cannot_auto_approve(self, mock_task):
        self._set_approval(True)
        purpose = DownloadRequestPurpose.objects.create(name='test', order=1)

        response = self.client.post('/api/download-request/', {
            'resource_name': 'Physico-chemical Data',
            'resource_type': 'CSV',
            'purpose': purpose.id,
            'auto_approved': 'True',
        })

        download_request = DownloadRequest.objects.get(
            id=response.json()['download_request_id'])
        self.assertFalse(download_request.approved)
