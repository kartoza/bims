import requests
from datetime import date

from django.contrib.sites.models import Site

from td_biblio.models.bibliography import Entry, Author, AuthorEntryRank
from td_biblio.utils.loaders import DOILoader, DOILoaderError
from geonode.documents.models import Document
from bims.utils.user import create_users_from_string
from bims.models import (
    DatabaseRecord,
    SourceReference,
    SourceReferenceBibliography,
    BimsDocument,
    BimsDocumentAuthorship
)
from bims.models.source_reference import SourceReferenceAuthor


def get_or_create_data_from_model(model, fields, create = True):
    """
    Get or create data from model.
    If multiple data returned then return the first one
    """
    try:
        if create:
            data, _ = model.objects.get_or_create(
                **fields
            )
        else:
            data = model.objects.get(
                **fields
            )
    except model.MultipleObjectsReturned:
        data = model.objects.filter(
            **fields
        )[0]
    except model.DoesNotExist:
        return None
    return data


def _apply_authors_and_date(source_reference, document_author, source_year):
    """Set source_date and source_authors on a source reference from CSV fields."""
    changed = False
    if source_year:
        try:
            source_reference.source_date = date(int(source_year), 1, 1)
            changed = True
        except ValueError:
            pass
    if changed:
        source_reference.save()
    if document_author:
        users = create_users_from_string(document_author)
        for rank, user in enumerate(users, start=1):
            author, _ = Author.objects.get_or_create(
                first_name=user.first_name,
                last_name=user.last_name,
                user=user
            )
            SourceReferenceAuthor.objects.get_or_create(
                source_reference=source_reference,
                author=author,
                defaults={'order': rank}
            )


def _set_document_authors(document, document_author):
    """Replace the authors of a document with the ones of the CSV, in order.

    Without this a document only has its owner as author.
    """
    users = create_users_from_string(document_author)
    if not users:
        return
    bims_document = BimsDocument.objects.filter(document=document).first()
    if not bims_document:
        bims_document = BimsDocument.objects.create(document=document)
    authorships = BimsDocumentAuthorship.objects.filter(
        bimsdocument=bims_document)
    current = list(
        authorships.order_by('ordering', 'id')
        .values_list('profile_id', flat=True))
    if current == [user.id for user in users]:
        return
    authorships.delete()
    for order, user in enumerate(users, start=1):
        BimsDocumentAuthorship.objects.create(
            bimsdocument=bims_document, profile=user, ordering=order)
    # Saving refreshes the source reference filter
    bims_document.save()


def process_source_reference(
        reference = None,
        reference_category = None,
        doi = None,
        document_link = None,
        document_url = None,
        document_title = None,
        document_author = None,
        source_year = None):
    """Processing source reference data from csv"""
    source_reference = None
    document_id = 0
    document = None
    source_reference_found = False

    if (
        not reference and
        not reference_category and
        not doi and
        not document_link and
        not document_url and
        not document_title and
        not document_author and
        not source_year
    ):
        return '', None

    if not reference:
        if document_title:
            reference = document_title
    if not document_title and reference:
        document_title = reference

    # If the reference is published report or thesis, author is required
    if (reference_category.lower().startswith('published') or
            'thesis' in reference_category.lower()) and not document_author:
        return 'Missing author for published book, report or thesis', None

    # if there is document link, get the id of the document
    if document_link:
        try:
            doc_split = document_link.split('/')
            document_id = int(doc_split[len(doc_split) - 1])
            document = Document.objects.get(id=document_id)
            _set_document_authors(document, document_author)

            # Check existing source reference from the document id
            source_reference = SourceReference.objects.filter(
                sourcereferencedocument__source_id=document.id
            ).first()
            if source_reference:
                return 'Reference found', source_reference

        except (ValueError, Document.DoesNotExist):
            return 'Document {} does not exist'.format(document_id), None

    # if there is document url, get or create document based on url
    if document_url:
        document_fields = {
            'doc_url': document_url,
            'title': document_title
        }
        if source_year:
            document_fields['date'] = date(
                year=int(source_year),
                month=1,
                day=1
            )
        authors = create_users_from_string(document_author)
        if len(authors) > 0:
            author = authors[0]
        else:
            author = None
        document_fields['owner'] = author
        document = get_or_create_data_from_model(
            Document,
            document_fields
        )
        try:
            bims_document, _ = BimsDocument.objects.get_or_create(
                document=document
            )
        except BimsDocument.MultipleObjectsReturned:
            bims_document = BimsDocument.objects.filter(
                document=document
            )[0]
        for author in authors:
            bims_document.authors.add(author)
        if document.title != document_title:
            document.title = document_title
            document.save()

    # if DOI provided, check in bibliography records
    if doi:
        entry = get_or_create_data_from_model(
            model=Entry,
            fields={
                'doi': doi
            },
            create=False
        )
        if not entry:
            doi_loader = DOILoader()
            try:
                doi_loader.load_records(DOIs=[doi])
                doi_loader.save_records()
                entry_fields = {
                    'doi__iexact': doi
                }
                entry = get_or_create_data_from_model(
                    Entry,
                    entry_fields,
                    create=False
                )
            except (
                    DOILoaderError,
                    requests.exceptions.HTTPError) as e:
                print(e)
            finally:
                if not entry:
                    return 'Error Fetching DOI : {doi}'.format(
                        doi=doi), None

        if entry and not source_reference:
            SourceReference.create_source_reference(
                category='bibliography',
                source_id=entry.id,
                note=None
            )
            try:
                source_reference, _ = (
                    SourceReferenceBibliography.objects.get_or_create(
                        source=entry
                    )
                )
            except SourceReferenceBibliography.MultipleObjectsReturned:
                source_reference = SourceReferenceBibliography.objects.filter(
                    source=entry
                ).first()

            source_reference_found = True

    if not source_reference_found:
        if (
                'peer-reviewed' in reference_category.lower()
        ):
            # Peer reviewed
            # should be bibliography type
            # If url, title, year, and author(s) exists, crete new entry
            if (
                    document_url is not None and
                    document_title and
                    document_author and
                    source_year
            ):
                optional_values = {}
                if doi:
                    optional_values['doi'] = doi
                entry, _ = Entry.objects.get_or_create(
                    url=document_url,
                    title=document_title,
                    publication_date=date(
                        int(source_year), 1, 1),
                    is_partial_publication_date=True,
                    type='article',
                    **optional_values
                )
                authors = create_users_from_string(document_author)
                rank = 1
                for author in authors:
                    _author, _ = Author.objects.get_or_create(
                        first_name=author.first_name,
                        last_name=author.last_name,
                        user=author
                    )
                    AuthorEntryRank.objects.get_or_create(
                        author=_author,
                        entry=entry,
                        rank=rank
                    )
                    rank += 1
                try:
                    source_reference = SourceReferenceBibliography.objects.get(
                        source=entry
                    )
                except SourceReferenceBibliography.DoesNotExist:
                    source_reference = (
                        SourceReferenceBibliography.objects.create(
                            source=entry
                        )
                    )
                except SourceReferenceBibliography.MultipleObjectsReturned:
                    source_reference = (
                        SourceReferenceBibliography.objects.filter(
                            source=entry
                        ).first()
                    )
            else:
                return 'Peer reviewed should have a DOI', None
        elif (
                reference_category.lower().startswith('published') or
                'thesis' in reference_category.lower()
        ):
            # Document
            if document:
                source_reference = (
                    SourceReference.create_source_reference(
                        category='document',
                        source_id=document.id,
                        note=None
                    )
                )
        elif 'database' in reference_category.lower():
            reference_name = document_title if document_title else reference
            db_lookup = {'name': reference_name}
            if document_url:
                db_lookup['url'] = document_url
            database_record, dr_created = (
                DatabaseRecord.objects.get_or_create(**db_lookup)
            )
            source_reference = (
                SourceReference.create_source_reference(
                    category='database',
                    source_id=database_record.id,
                    note=None
                )
            )
            _apply_authors_and_date(
                source_reference, document_author, source_year)
        else:
            # Unpublished data
            reference_name = reference
            source_reference = (
                SourceReference.create_source_reference(
                    category=None,
                    source_id=None,
                    note=reference_name
                )
            )
            _apply_authors_and_date(
                source_reference, document_author, source_year)
    if (
            document and
            source_reference and
            not isinstance(source_reference.source, Document)):
        source_reference.document = document
        source_reference.save()

    if reference and source_reference:
        source_reference.source_name = reference
        source_reference.active_sites.add(
            Site.objects.get_current()
        )
        source_reference.save()
    elif reference and not source_reference:
        return 'Reference {} is not created'.format(
                reference), None

    return 'Reference created', source_reference
