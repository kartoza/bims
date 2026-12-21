import uuid
from unittest.mock import patch

import factory
from django.db.models import signals
from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient

from preferences import preferences

from bims.models import generate_site_code
from bims.models.site_setting import SiteSetting
from django.urls import reverse
from rest_framework import status

from bims.tests.model_factories import UserF, LocationSiteF, LocationContextGroupF, LayerF
from bims.location_site.river import fetch_river_name
from bims.utils.site_code import (
    SANPARK_PARK_KEY, wetland_catchment, fbis_catchment_generator,
    open_waterbody_catchment
)


def mocked_fetch_river_name(latitude, longitude):
    return 'GEOCONTEXT RIVER'


def mocked_fbis_catchment_generator(location_site, lat, lon, river_name):
    return 'TEST', 'CASE'


class TestGetSiteCode(FastTenantTestCase):
    @patch(
        'bims.location_site.river.fetch_river_name', mocked_fetch_river_name)
    @patch(
        'bims.utils.site_code.fbis_catchment_generator',
        mocked_fbis_catchment_generator)
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_get_fbis_site_code(self):
        location_site = LocationSiteF.create()
        api_url = reverse('get-site-code') + f'?site_id={location_site.id}'
        site_setting = preferences.SiteSetting

        if not site_setting:
            site_setting = SiteSetting.objects.create()

        if site_setting:
            site_setting.site_code_generator = 'fbis'
            site_setting.save()

        client = TenantClient(self.tenant)

        user = UserF.create(is_superuser=True)
        client.login(
            username=user.username,
            password='password'
        )

        res = client.get(api_url)
        self.assertEqual(
            res.status_code, status.HTTP_200_OK
        )
        self.assertTrue(
            res.json()['river'],
            'GEOCONTEXT RIVER'
        )


    @patch('bims.utils.site_code.query_features')
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_get_sanparks_site_code(self, mock_query):
        client = TenantClient(self.tenant)
        location_site = LocationSiteF.create(name='test')
        site_setting = preferences.SiteSetting

        group = LocationContextGroupF.create(
            name=SANPARK_PARK_KEY,
            key=str(uuid.uuid4()),
            layer_identifier='park_name'
        )

        user = UserF.create(is_superuser=True)
        LayerF.create(
            unique_id=group.key,
            created_by=user
        )

        mock_query.return_value = {
            'result': [
                {
                    'feature': {
                        'park_name': 'KrugerNationalPark'
                    }
                }
            ]
        }

        if not site_setting:
            site_setting = SiteSetting.objects.create()

        if site_setting:
            site_setting.default_data_source = 'sanparks'
            site_setting.site_code_generator = 'sanparks'
            site_setting.save()

        site_code, catchment_data = generate_site_code(
            location_site=location_site,
            lat=location_site.latitude,
            lon=location_site.longitude
        )
        self.assertTrue(
            'KRU' in site_code
        )


class TestWetlandCatchment(FastTenantTestCase):
    def _make_patches(self):
        layer_patch = patch('bims.utils.site_code.Layer')
        catchments_patch = patch(
            'bims.utils.site_code._get_catchments_data',
            return_value=({}, {})
        )
        return layer_patch, catchments_patch

    def test_wetland_name_from_wetland_data(self):
        layer_patch, catchments_patch = self._make_patches()
        with layer_patch as mock_layer, catchments_patch:
            mock_layer.objects.filter.return_value.first.return_value = None
            _, site_code = wetland_catchment(
                lat=-26.0, lon=28.0,
                wetland_data={'name': 'Blesbokspruit'},
                user_wetland_name=''
            )
        self.assertIn('Bles', site_code)

    def test_wetland_name_from_user_wetland_name(self):
        layer_patch, catchments_patch = self._make_patches()
        with layer_patch as mock_layer, catchments_patch:
            mock_layer.objects.filter.return_value.first.return_value = None
            _, site_code = wetland_catchment(
                lat=-26.0, lon=28.0,
                wetland_data={},
                user_wetland_name='Lakeside'
            )
        self.assertIn('Lake', site_code)

    def test_wetland_name_unspecified_when_no_name(self):
        layer_patch, catchments_patch = self._make_patches()
        with layer_patch as mock_layer, catchments_patch:
            mock_layer.objects.filter.return_value.first.return_value = None
            _, site_code = wetland_catchment(
                lat=-26.0, lon=28.0,
                wetland_data={},
                user_wetland_name=''
            )
        self.assertIn('UNSP', site_code)

    def test_user_wetland_name_supersedes_wetland_data(self):
        layer_patch, catchments_patch = self._make_patches()
        with layer_patch as mock_layer, catchments_patch:
            mock_layer.objects.filter.return_value.first.return_value = None
            _, site_code = wetland_catchment(
                lat=-26.0, lon=28.0,
                wetland_data={'name': 'Blesbokspruit'},
                user_wetland_name='Lakeside'
            )
        self.assertIn('Lake', site_code)
        self.assertNotIn('Bles', site_code)


class TestFetchRiverName(FastTenantTestCase):
    """The river name of the site form, as for the site code."""

    @patch('requests.get')
    @patch('bims.utils.geometry.get_feature_data', return_value='Vaal')
    def test_uses_the_river_within_100_metres(self, mock_feature, mock_get):
        self.assertEqual(fetch_river_name(-26.0, 28.0), 'Vaal')
        self.assertEqual(mock_feature.call_args.kwargs['tolerance'], 100)
        mock_get.assert_not_called()

    @patch('requests.get')
    @patch('bims.utils.geometry.get_feature_data', return_value='')
    def test_no_geocontext_name_when_the_rivers_layer_exists(
            self, mock_feature, mock_get):
        LayerF.create(name='SA_RIVERS', created_by=UserF.create())
        self.assertEqual(fetch_river_name(-26.0, 28.0), '')
        mock_get.assert_not_called()


class TestFbisCatchmentGenerator(FastTenantTestCase):

    @patch('bims.utils.site_code.get_feature_data', return_value='')
    @patch('bims.utils.site_code.get_river_feature_data')
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_explicit_river_name_supersedes_everything(
            self, mock_get_river_feature_data, mock_get_feature_data):
        location_site = LocationSiteF.create(
            legacy_river_name='LegacyRiver'
        )
        catchment_code, _ = fbis_catchment_generator(
            location_site=location_site,
            lat=-26.0, lon=28.0,
            river_name='UserRiver'
        )
        self.assertIn('USER', catchment_code)
        mock_get_river_feature_data.assert_not_called()

    @patch('bims.utils.site_code.get_feature_data', return_value='')
    @patch(
        'bims.utils.site_code.get_river_feature_data',
        return_value='NearbyRiver')
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_legacy_river_name_supersedes_nearby_river_lookup(
            self, mock_get_river_feature_data, mock_get_feature_data):
        location_site = LocationSiteF.create(
            legacy_river_name='LegacyRiver'
        )
        catchment_code, _ = fbis_catchment_generator(
            location_site=location_site,
            lat=-26.0, lon=28.0
        )
        self.assertIn('LEGA', catchment_code)
        self.assertNotIn('NEAR', catchment_code)
        mock_get_river_feature_data.assert_not_called()

    @patch('bims.utils.site_code.get_feature_data', return_value='')
    @patch(
        'bims.utils.site_code.get_river_feature_data',
        return_value='NearbyRiver')
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_falls_back_to_nearby_river_lookup_when_no_stored_name(
            self, mock_get_river_feature_data, mock_get_feature_data):
        location_site = LocationSiteF.create()
        catchment_code, _ = fbis_catchment_generator(
            location_site=location_site,
            lat=-26.0, lon=28.0
        )
        self.assertIn('NEAR', catchment_code)

    @patch('bims.utils.site_code.get_feature_data', return_value='')
    @patch('bims.utils.site_code.get_river_feature_data', return_value='')
    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_unspecified_when_no_river_name_is_found(
            self, mock_get_river_feature_data, mock_get_feature_data):
        location_site = LocationSiteF.create()
        catchment_code, _ = fbis_catchment_generator(
            location_site=location_site,
            lat=-26.0, lon=28.0
        )
        self.assertTrue(catchment_code.endswith('UNSP'))
        self.assertEqual(location_site.river.name, 'Unspecified')
        for call in mock_get_river_feature_data.call_args_list:
            self.assertEqual(call.kwargs['tolerance'], 100)


class TestOpenWaterbodyCatchment(FastTenantTestCase):

    def _make_patches(self):
        layer_patch = patch('bims.utils.site_code.Layer')
        catchments_patch = patch(
            'bims.utils.site_code._get_catchments_data',
            return_value=({}, {})
        )
        river_feature_patch = patch(
            'bims.utils.site_code.get_river_feature_data',
            return_value='NearbyRiver'
        )
        return layer_patch, catchments_patch, river_feature_patch

    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_user_river_name_supersedes_everything(self):
        layer_patch, catchments_patch, river_feature_patch = (
            self._make_patches()
        )
        location_site = LocationSiteF.create(
            legacy_river_name='LegacyRiver'
        )
        with layer_patch as mock_layer, catchments_patch, \
                river_feature_patch as mock_river_feature:
            mock_layer.objects.filter.return_value.first.return_value = None
            site_code = open_waterbody_catchment(
                lat=-26.0, lon=28.0,
                user_open_waterbody_name='UserWaterbody',
                location_site=location_site
            )
        self.assertIn('USER', site_code)
        mock_river_feature.assert_not_called()

    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_legacy_river_name_supersedes_nearby_river_lookup(self):
        layer_patch, catchments_patch, river_feature_patch = (
            self._make_patches()
        )
        location_site = LocationSiteF.create(
            legacy_river_name='LegacyRiver'
        )
        with layer_patch as mock_layer, catchments_patch, \
                river_feature_patch as mock_river_feature:
            mock_layer.objects.filter.return_value.first.return_value = None
            site_code = open_waterbody_catchment(
                lat=-26.0, lon=28.0,
                user_open_waterbody_name='',
                location_site=location_site
            )
        self.assertIn('LEGA', site_code)
        self.assertNotIn('NEAR', site_code)
        mock_river_feature.assert_not_called()

    @factory.django.mute_signals(signals.pre_save, signals.post_save)
    def test_falls_back_to_nearby_river_lookup_when_no_stored_name(self):
        layer_patch, catchments_patch, river_feature_patch = (
            self._make_patches()
        )
        location_site = LocationSiteF.create()
        with layer_patch as mock_layer, catchments_patch, river_feature_patch:
            mock_layer.objects.filter.return_value.first.return_value = None
            site_code = open_waterbody_catchment(
                lat=-26.0, lon=28.0,
                user_open_waterbody_name='',
                location_site=location_site
            )
        self.assertIn('NEAR', site_code)
