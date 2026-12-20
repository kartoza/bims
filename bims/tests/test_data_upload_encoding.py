import mock

from django.core.files.uploadedfile import SimpleUploadedFile
from django_tenants.test.cases import FastTenantTestCase

from bims.scripts.data_upload import DataCSVUpload
from bims.tests.model_factories import UploadSessionF


class TestDataUploadEncoding(FastTenantTestCase):
    authors = 'Érica Tovela, Kelvin Da Conceição and Vilma Chaúque'

    def _read_authors(self, encoding):
        content = f'Author(s)\n"{self.authors}"\n'.encode(encoding)
        uploader = DataCSVUpload()
        uploader.upload_session = UploadSessionF.create(
            process_file=SimpleUploadedFile('authors.csv', content))
        rows = []
        with mock.patch.object(
            uploader, 'process_csv_dict_reader',
            side_effect=lambda: rows.extend(uploader.csv_dict_reader)
        ):
            uploader.start()
        return rows[0]['Author(s)']

    def test_accents_are_kept(self):
        for encoding in ('utf-8', 'utf-8-sig', 'cp1252'):
            self.assertEqual(self._read_authors(encoding), self.authors)
