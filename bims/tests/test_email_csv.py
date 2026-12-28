import os
import tempfile

from django.core import mail
from django.test import override_settings
from django_tenants.test.cases import FastTenantTestCase

from bims.models.download_request import DownloadRequest
from bims.tasks.email_csv import send_csv_via_email
from bims.tests.model_factories import UserF


class TestSendHeldRequest(FastTenantTestCase):

    def test_sends_after_approval(self):
        user = UserF.create()
        with tempfile.TemporaryDirectory() as media_root:
            with override_settings(MEDIA_ROOT=media_root):
                csv_file = os.path.join(media_root, 'data.csv')
                with open(csv_file, 'w') as handle:
                    handle.write('name,value\na,1\n')
                download_request = DownloadRequest.objects.create(
                    requester=user, resource_type=DownloadRequest.XLS)

                send_csv_via_email(
                    user.id, csv_file,
                    download_request_id=download_request.id)
                self.assertEqual(len(mail.outbox), 0)

                download_request.refresh_from_db()
                download_request.approved = True
                download_request.save()
                send_csv_via_email(
                    user.id, download_request.request_file.path,
                    file_name=download_request.request_category,
                    download_request_id=download_request.id)

        self.assertEqual(len(mail.outbox), 1)

    def test_sends_without_file_name(self):
        user = UserF.create()
        with tempfile.TemporaryDirectory() as media_root:
            with override_settings(MEDIA_ROOT=media_root):
                csv_file = os.path.join(media_root, 'data.csv')
                with open(csv_file, 'w') as handle:
                    handle.write('name,value\na,1\n')

                send_csv_via_email(user.id, csv_file, file_name='')

        self.assertEqual(len(mail.outbox), 1)
