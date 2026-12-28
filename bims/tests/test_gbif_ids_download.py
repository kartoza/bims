import os
import tempfile

from django.core import mail
from django.test import override_settings
from django_tenants.test.cases import FastTenantTestCase

from bims.api_views.location_site import (
    _gbif_species_link,
    generate_gbif_ids_data,
)
from bims.models.download_request import DownloadRequest
from bims.models.taxonomy import Taxonomy
from bims.tests.model_factories import UserF


class TestGbifIdsDownload(FastTenantTestCase):

    def test_sends_file_without_gbif_records(self):
        # The factory can give the first user id 0, which reads as no user
        user = UserF.create(id=1000)
        download_request = DownloadRequest.objects.create(
            requester=user, resource_name='GBIF ids', approved=True)

        with tempfile.TemporaryDirectory() as media_root:
            with override_settings(MEDIA_ROOT=media_root):
                path_file = os.path.join(media_root, 'gbif.csv')
                generate_gbif_ids_data(
                    path_file,
                    {'downloadRequestId': str(download_request.id)},
                    send_email=True,
                    user_id=user.id)
                with open(path_file) as handle:
                    content = handle.read().strip()

        self.assertEqual(
            content, 'TAXON,GBIF SPECIES LINK,GBIF OCCURRENCE LINK')
        self.assertEqual(len(mail.outbox), 1)

    def test_species_link_uses_col_id(self):
        self.assertEqual(
            _gbif_species_link(Taxonomy(col_id='6DBT', gbif_key=1)),
            'https://www.gbif.org/taxon/6DBT')
        self.assertEqual(
            _gbif_species_link(Taxonomy(gbif_key=1)),
            'https://www.gbif.org/species/1')
        self.assertEqual(_gbif_species_link(Taxonomy()), '-')
