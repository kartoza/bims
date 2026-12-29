# coding=utf-8
"""CSV reports for the dangling data cleanup e-mail."""
import csv
import io

from django.urls import reverse

from bims.utils.domain import get_current_domain


def _text(value):
    """Stringify a value, preventing spreadsheets from running it."""
    value = '' if value is None else str(value)
    if value.startswith(('=', '+', '-', '@', '\t', '\r')):
        return f"'{value}"
    return value


def _user(user):
    if not user:
        return ''
    return _text(user.get_full_name() or user.username)


def _write_csv(header, rows):
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(header)
    writer.writerows(rows)
    return output.getvalue()


def survey_csv(surveys, include_links):
    """
    :param surveys: Survey queryset
    :param include_links: add links to the forms, only useful while the
        records still exist
    """
    header = [
        'Survey ID', 'Date', 'Site ID', 'Site code', 'Site name',
        'Collector', 'Owner', 'Validated'
    ]
    base_url = ''
    if include_links:
        header += ['Survey form', 'Site form']
        base_url = f'https://{get_current_domain()}'

    def rows():
        for survey in surveys.select_related(
                'site', 'owner', 'collector_user').order_by('pk').iterator():
            site = survey.site
            row = [
                survey.pk,
                survey.date,
                site.pk if site else '',
                _text(site.site_code) if site else '',
                _text(site.name) if site else '',
                _user(survey.collector_user) or _text(survey.collector_string),
                _user(survey.owner),
                'Yes' if survey.validated else 'No',
            ]
            if include_links:
                row.append(base_url + reverse(
                    'site-visit-update', args=[survey.pk]))
                row.append(
                    f"{base_url}{reverse('location-site-update-form')}"
                    f"?id={site.pk}" if site else '')
            yield row

    return _write_csv(header, rows())


def location_site_csv(sites, include_links):
    """
    :param sites: LocationSite queryset
    :param include_links: add links to the forms, only useful while the
        records still exist
    """
    header = [
        'Site ID', 'Site code', 'User site code', 'Site name', 'River',
        'Ecosystem type', 'Latitude', 'Longitude', 'Owner', 'Creator',
        'Date created', 'Description'
    ]
    base_url = ''
    if include_links:
        header.append('Site form')
        base_url = f'https://{get_current_domain()}'

    def rows():
        for site in sites.select_related(
                'river', 'owner', 'creator').order_by('pk').iterator():
            row = [
                site.pk,
                _text(site.site_code),
                _text(site.legacy_site_code),
                _text(site.name),
                _text(site.river.name) if site.river else '',
                _text(site.ecosystem_type),
                site.latitude,
                site.longitude,
                _user(site.owner),
                _user(site.creator),
                site.date_created,
                _text(site.site_description),
            ]
            if include_links:
                row.append(
                    f"{base_url}{reverse('location-site-update-form')}"
                    f"?id={site.pk}")
            yield row

    return _write_csv(header, rows())
