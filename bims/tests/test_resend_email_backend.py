import base64
from types import SimpleNamespace
from unittest import mock

from django.core.mail import EmailMessage
from django.test import SimpleTestCase

from bims.resend_email_backend import ResendBackend


class ResendBackendAttachmentTest(SimpleTestCase):

    def _sent_attachment(self, filename, content, mimetype):
        email = EmailMessage(
            subject='Report', body='Body',
            from_email='from@example.com', to=['to@example.com'])
        email.attach(filename, content, mimetype)
        site_setting = SimpleNamespace(
            resend_api_key='key', default_from_email='')
        with mock.patch(
            'bims.resend_email_backend.preferences',
            SimpleNamespace(SiteSetting=site_setting)
        ), mock.patch(
            'bims.resend_email_backend.requests.post',
            return_value=mock.Mock(status_code=200)
        ) as post:
            self.assertEqual(ResendBackend().send_messages([email]), 1)
        return post.call_args.kwargs['json']['attachments'][0]

    def test_text_attachment(self):
        content = 'id,name\n1,Mokolo Rivière\n'
        for value in (content, content.encode('utf-8')):
            with self.subTest(type=type(value)):
                attachment = self._sent_attachment(
                    'surveys.csv', value, 'text/csv')
                self.assertEqual(
                    base64.b64decode(attachment['content']).decode('utf-8'),
                    content)
                self.assertEqual(attachment['filename'], 'surveys.csv')
                self.assertEqual(attachment['content_type'], 'text/csv')

    def test_binary_attachment(self):
        content = b'\x89PNG\x00\xff'
        attachment = self._sent_attachment('a.png', content, 'image/png')
        self.assertEqual(base64.b64decode(attachment['content']), content)
