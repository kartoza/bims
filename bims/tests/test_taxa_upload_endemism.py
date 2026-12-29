from django_tenants.test.cases import FastTenantTestCase
from mock import mock

from bims.models import Endemism, TaxonomyUpdateProposal
from bims.scripts.taxa_upload import TaxaProcessor
from bims.tests.model_factories import (
    TaxonGroupF,
    TaxonomyF,
    UploadSessionF,
    UserF,
)


@mock.patch('bims.scripts.taxa_upload.get_species_by_col_id', return_value=None)
@mock.patch('bims.scripts.taxa_upload.get_species', return_value=None)
@mock.patch('bims.scripts.taxa_upload.fetch_all_species_from_gbif',
            return_value=None)
class TestTaxaUploadEndemismRemoval(FastTenantTestCase):

    def setUp(self):
        self.taxon_group = TaxonGroupF.create()
        self.endemism = Endemism.objects.create(name='Endemic')
        self.family = TaxonomyF.create(
            canonical_name='Endemidae', rank='FAMILY')
        self.genus = TaxonomyF.create(
            canonical_name='Endemus', rank='GENUS', parent=self.family)
        self.taxonomy = TaxonomyF.create(
            canonical_name='Endemus testus',
            scientific_name='Endemus testus',
            rank='SPECIES',
            taxonomic_status='ACCEPTED',
            parent=self.genus,
            endemism=self.endemism,
        )

    def _upload(self, auto_validate, **extra):
        row = {
            'Taxon Rank': 'Species',
            'Family': 'Endemidae',
            'Genus': 'Endemus',
            'Taxon': 'Endemus testus',
            'Taxonomic status': 'accepted',
            'On GBIF': 'No',
            **extra,
        }
        processor = TaxaProcessor()
        processor.upload_session = UploadSessionF.create(
            module_group=self.taxon_group)
        errors = []
        processor.handle_error = lambda row, message: errors.append(message)
        processor.finish_processing_row = lambda row, taxonomy: None
        with mock.patch(
                'bims.scripts.taxa_upload.preferences') as mock_preferences:
            mock_preferences.SiteSetting.auto_validate_taxa_on_upload = (
                auto_validate)
            processor.process_data(row, self.taxon_group)
        self.assertEqual(errors, [])
        self.taxonomy.refresh_from_db()

    def _approve(self):
        proposal = TaxonomyUpdateProposal.objects.get(
            original_taxonomy=self.taxonomy, status='pending')
        proposal.approve(
            UserF.create(is_superuser=True), suppress_emails=True)
        self.taxonomy.refresh_from_db()

    def test_blank_endemism_removes_it(self, *mocks):
        self._upload(True, Endemism='')
        self.assertIsNone(self.taxonomy.endemism)

    def test_missing_endemism_column_keeps_it(self, *mocks):
        self._upload(True)
        self.assertEqual(self.taxonomy.endemism, self.endemism)

    def test_blank_endemism_removes_it_on_approval(self, *mocks):
        self._upload(False, Endemism='')
        self.assertEqual(self.taxonomy.endemism, self.endemism)
        self._approve()
        self.assertIsNone(self.taxonomy.endemism)
        self.assertNotIn('clear_endemism', self.taxonomy.additional_data)

    def test_missing_endemism_column_keeps_it_on_approval(self, *mocks):
        self._upload(False)
        self._approve()
        self.assertEqual(self.taxonomy.endemism, self.endemism)
