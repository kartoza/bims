import difflib
import json
import logging
import re

import requests
from django.db import transaction

from bims.api_views.taxon_update import create_taxon_proposal
from bims.models.taxon_group import TaxonGroup
from bims.scripts.collections_upload_source_reference import get_or_create_data_from_model

from bims.scripts.species_keys import *  # noqa
from bims.enums import TaxonomicRank
from bims.models import (
    Taxonomy,
    Endemism,
    IUCNStatus,
    IUCN_CATEGORIES,
    VernacularName,
    ORIGIN_CATEGORIES, TaxonTag, SourceReference,
    SourceReferenceBibliography,
    Invasion, SpeciesGroup, TaxonOrigin,
    TaxonNationalConservationAssessment,
)
from bims.models.taxonomy_update_proposal import CLEAR_ENDEMISM_KEY
from bims.templatetags import is_fada_site
from bims.utils.fetch_gbif import (
    fetch_all_species_from_gbif, fetch_gbif_vernacular_names, harvest_synonyms_for_accepted_taxonomy
)
from bims.utils.taxonomy import resolve_addendum_code, strip_addendum_from_name
from bims.scripts.data_upload import DataCSVUpload
from bims.utils.gbif import get_species, get_species_by_col_id
from bims.utils.gbif_http import describe_request_error, max_retries
from td_biblio.exceptions import DOILoaderError
from td_biblio.models import Entry
from td_biblio.utils.loaders import DOILoader

from preferences import preferences

logger = logging.getLogger('bims')

NAME_SIM_THRESHOLD = 0.70
UPLOAD_OUTPUT_COLUMNS = {'error_message', 'link'}
_TRUTHY = {'y', 'true', 't', '✓'}
INFRA_MARKER_RE = re.compile(
    r'\b(?:subsp|ssp|subspecies|var|variety|forma|form|f)\.?\b',
    re.IGNORECASE
)

IS_FIELD_RE = re.compile(r'^\s*IS[\s_:-]*(.+?)\s*$', re.IGNORECASE)

def _norm_park_label(s: str) -> str:
    return re.sub(r'\s+', ' ', (s or '').strip()).lower()

def _as_truthy(val) -> bool:
    if val is None:
        return False
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in _TRUTHY

def _norm_key_label(s: str) -> str:
    # Remove "(y/n)" and collapse whitespace
    return re.sub(r'\s+', ' ', re.sub(r'\(y/n\)', '', str(s), flags=re.IGNORECASE)).strip()

def _safe_upper(s):
    return str(s or '').upper()

def _safe_strip(s):
    return str(s or '').strip()

def network_error_message(exc, subject: str) -> str:
    """Error for a row whose GBIF/COL request failed after every retry."""
    attempts = max_retries() + 1
    return (
        f"Could not reach GBIF/COL for {subject} after {attempts} "
        f"attempt{'s' if attempts != 1 else ''} ({describe_request_error(exc)}). "
        f"This is a temporary network problem; upload this row again."
    )


def _canon(s: str) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip().lower()

def _norm_taxon_for_similarity(s: str) -> str:
    """
    Canonicalize a taxon string for name matching:
      - lowercase + collapse whitespace (via _canon)
      - drop infraspecific markers like 'subsp.', 'var.', 'f.'
    """
    s = _canon(s)
    s = INFRA_MARKER_RE.sub(' ', s)
    return re.sub(r'\s+', ' ', s).strip()


def _bare_subgenus(subgenus_val: str, genus_name: str = '') -> str:
    """
    Return the bare subgenus epithet from a raw column value.
    Guards against values that already carry the genus prefix or parentheses,
    e.g. "Thraulus (Thraulus)" or "(Thraulus)" both reduce to "Thraulus".
    """
    name = (subgenus_val or '').strip()
    # Strip surrounding parens first: "(Thraulus)" -> "Thraulus"
    name = name.strip('()')
    # Strip leading genus prefix: "Thraulus Thraulus" -> "Thraulus"
    # But only when something remains afterwards — a nominotypical subgenus
    # (subgenus name equal to the genus name, e.g. "Candona (Candona)") has
    # nothing left after stripping and must keep its bare name as-is.
    if genus_name and name.lower().startswith(genus_name.lower()):
        remainder = name[len(genus_name):].strip().strip('()')
        if remainder:
            name = remainder
    return name


def _has_infraspecific_epithet(name: str, epithet: str) -> bool:
    """
    True when `name` already carries `epithet` as its third (infraspecific)
    epithet. Epithets are compared token by token after the genus, so an
    autonym such as "Cyprideis salebrosa salebrosa" is not mistaken for the
    binomial "Cyprideis salebrosa" just because the epithet repeats.
    """
    tokens = [
        t for t in _canon(name).split()[1:]
        if not (t.startswith('(') and t.endswith(')'))
    ]
    return epithet.strip().lower() in tokens[1:]


class TaxaProcessor(object):

    all_keys = {}

    def _get_or_create_vernacular_singleton(self, name: str, language: str | None):
        """
        Robustly fetch a single VernacularName without raising MultipleObjectsReturned.
        If multiples exist, return the earliest one. If none, create one.
        """
        name = re.sub(r'\s+', ' ', (name or '').strip())
        language = (language or '').strip() or None

        qs = VernacularName.objects.filter(
            name=name,
            language=language,
            is_upload=True
        ).order_by('id')

        obj = qs.first()
        if obj:
            return obj

        return VernacularName.objects.create(
            name=name,
            language=language,
            is_upload=True
        )

    def _update_taxon_and_proposal(self, taxonomy, proposal, use_proposal, new_taxon, field, value):
        # Apply on taxonomy for brand-new objects or when proposals are disabled.
        if new_taxon or not use_proposal:
            setattr(taxonomy, field, value)
        # Apply on proposal when proposals are enabled.
        if use_proposal and proposal is not None:
            setattr(proposal, field, value)

    def _compose_species_name(self, row, rank: str = '') -> str:
        """
        Return a canonical binomial/trinomial, including subgenus parenthetical when present.

        • If the species cell already starts with the genus, normalize capitalization.
        • Otherwise prepend the genus.
        • Always force epithets (everything after the genus) to lower-case.
        • When a SubGenus column value is present, inserts it as "(SubGenusName)" after the genus.
        • When rank is SubSpecies and a SubSpecies column value is present, appends it
          as the trinomial's third epithet, so the composed name isn't mistaken for
          (and doesn't get overridden by) the parent species' binomial.
        """
        genus = _safe_strip(self.get_row_value(row, GENUS))
        subgenus = _safe_strip(self.get_row_value(row, SUBGENUS))
        species = _safe_strip(self.get_row_value(row, SPECIES))

        if not species:
            species = _safe_strip(self.get_row_value(row, TAXON))

        if not genus or not species:
            return species or genus

        genus_cap = genus[:1].upper() + genus[1:].lower()

        parts = species.split()
        non_paren = [p for p in parts if not (p.startswith('(') and p.endswith(')'))]
        if non_paren and non_paren[0].lower() == genus.lower():
            epithet_tokens = [w.lower() for w in non_paren[1:]]
        else:
            epithet_tokens = [w.lower() for w in non_paren]
        epithet = ' '.join(epithet_tokens)

        if subgenus:
            subgenus = _bare_subgenus(subgenus, genus)
            name = f'{genus_cap} ({subgenus}) {epithet}'.strip()
        elif species.lower().startswith(genus.lower() + ' '):
            rest = species.split(' ', 1)[1] if ' ' in species else ''
            name = f'{genus_cap} {" ".join(w.lower() for w in rest.split())}'.strip()
        else:
            species_lc = parts[0].lower()
            epithets = ' '.join(p.lower() for p in parts[1:]) if len(parts) > 1 else ''
            tail = f' {epithets}' if epithets else ''
            name = f'{genus_cap} {species_lc}{tail}'.strip()

        rank_l = (rank or '').lower()
        if 'sub' in rank_l and 'species' in rank_l:
            sub_species_epithet = _safe_strip(self.get_row_value(row, SUBSPECIES))
            if sub_species_epithet and not _has_infraspecific_epithet(name, sub_species_epithet):
                name = f'{name} {sub_species_epithet.lower()}'.strip()

        return name

    def _fix_species_like(self, row, name: str) -> str:
        """
        Ensure Genus prefix is present and normalize casing:
        Genus Capitalized, epithets lower-case.
        Parenthetical subgenus tokens (e.g. "(Stegomyia)") are preserved as-is.
        """
        name = (name or '').strip()
        if not name:
            return name
        genus = _safe_strip(self.get_row_value(row, GENUS))
        parts = name.split()
        if not parts:
            return name

        def _normalize_token(t: str) -> str:
            return t if (t.startswith('(') and t.endswith(')')) else t.lower()

        if genus:
            genus_cap = genus[:1].upper() + genus[1:].lower()
            if name.lower().startswith(genus.lower() + ' '):
                rest = ' '.join(_normalize_token(w) for w in parts[1:])
                return f'{genus_cap} {rest}'.strip()
            rest = ' '.join(_normalize_token(w) for w in parts)
            return f'{genus_cap} {rest}'.strip()

        head = parts[0][:1].upper() + parts[0][1:].lower()
        tail = ' '.join(_normalize_token(w) for w in parts[1:])
        return f'{head} {tail}'.strip()

    def _choose_taxon_display_name(self, row, rank: str, taxonomic_status: str,
                                   csv_taxon: str, composed_taxon: str) -> str:
        """
        Decide canonical/binomial name:
        - Synonyms: prefer CSV; ensure species-like names have Genus prefix/casing.
        - Species/subspecies (non-synonym): choose the one closer to the composed target.
        - Higher ranks: prefer CSV if present, else composed.
        """
        csv_taxon = _safe_strip(csv_taxon)
        composed_taxon = _safe_strip(composed_taxon)
        rank_l = (rank or '').lower()
        status_l = (taxonomic_status or '').strip().lower()
        is_species_like = 'species' in rank_l
        is_subgenus = 'subgenus' in rank_l

        if is_subgenus:
            subgenus_name = _safe_strip(self.get_row_value(row, SUBGENUS))
            genus_name = _safe_strip(self.get_row_value(row, GENUS))
            if subgenus_name and genus_name:
                genus_cap = genus_name[:1].upper() + genus_name[1:].lower()
                subgenus_name = _bare_subgenus(subgenus_name, genus_name)
                return f'{genus_cap} ({subgenus_name})'
            return subgenus_name or composed_taxon

        if _canon(csv_taxon) == _canon(composed_taxon):
            return composed_taxon

        if 'synonym' in status_l:
            return csv_taxon

        if is_species_like:
            target = self._compose_species_name(row, rank=rank)
            r_csv = difflib.SequenceMatcher(
                None, _canon(csv_taxon), _canon(target)).ratio() if csv_taxon else 0.0
            r_cmp = difflib.SequenceMatcher(
                None, _canon(composed_taxon), _canon(target)).ratio() if composed_taxon else 0.0
            name = composed_taxon if r_cmp >= r_csv else csv_taxon
            return self._fix_species_like(row, name) if name else composed_taxon

        return csv_taxon or composed_taxon

    def add_taxon_to_taxon_group(self, taxonomy: Taxonomy, taxon_group: TaxonGroup, validated: bool = True, use_proposal: bool = False):
        """
        Add or update the relationship between a taxonomy and a taxon group,
        ensuring the 'is_validated' field is properly set in the through table.
        Also ensures that if the taxonomy is a synonym, its accepted taxonomy is added to the group.
        """
        taxon_group.taxonomies.add(
            taxonomy,
            through_defaults={'is_validated': validated}
        )
        if not validated:
            taxon_group.taxonomies.through.objects.filter(
                taxongroup=taxon_group,
                taxonomy=taxonomy
            ).update(is_validated=False)

        # Ensure accepted taxonomy is added if this is a synonym
        if taxonomy.accepted_taxonomy:
            from bims.api_views.taxon_update import ensure_accepted_taxonomy_in_group
            ensure_accepted_taxonomy_in_group(taxonomy, taxon_group, use_proposal=use_proposal)

    def add_taxon_to_taxon_group_unvalidated(self, taxonomy, taxon_group):
        """
        Helper for legacy callers. Note: this base implementation uses validated=True.
        TaxaCSVUpload overrides this to respect site preferences.
        """
        self.add_taxon_to_taxon_group(taxonomy, taxon_group, validated=True)

    def handle_error(self, row, message):
        pass

    def finish_processing_row(self, row, taxonomy):
        pass

    def rank_name(self, taxon: Taxonomy):
        return (taxon.rank or '').upper() if taxon and taxon.rank else ''

    def get_row_value(self, row, key):
        """
        Return value with normalization:
        - Treat numeric 0 or string "0" as missing (None).
        """
        val = DataCSVUpload.row_value(row, key, self.all_keys)
        if val is None:
            return None
        if isinstance(val, (int, float)) and val == 0:
            return None
        s = str(val).strip()
        if s == "0":
            return None
        return val

    def _clean_additional_data(self, row) -> dict:
        """
        Build cleaned dict for additional_data
        """
        cleaned = {}
        is_by_park_norm = {}

        for key in row.keys():
            if isinstance(key, str) and key.startswith('_') and isinstance(row, dict):
                meta_val = row.get(key)
                if meta_val is None:
                    continue
                try:
                    json.dumps(meta_val)
                    cleaned[key] = meta_val
                except TypeError:
                    cleaned[key] = str(meta_val)
                continue

            if isinstance(key, str) and key.strip().lower() in UPLOAD_OUTPUT_COLUMNS:
                continue

            val = self.get_row_value(row, key)
            if val is None:
                continue

            if isinstance(key, str):
                m = IS_FIELD_RE.match(key)
                if m:
                    park_label_raw = re.sub(r'\s+', ' ',
                                            m.group(1).replace('_', ' ').strip())
                    if park_label_raw:
                        is_by_park_norm[_norm_park_label(park_label_raw)] = val

            if isinstance(val, str):
                s = re.sub(r'\s+', ' ', val).strip()
                if not s:
                    continue
                cleaned[key] = s
                continue

            if isinstance(val, (int, float, bool)):
                cleaned[key] = val
                continue

            try:
                json.dumps(val)
                cleaned[key] = val
            except TypeError:
                cleaned[key] = str(val)

        if is_by_park_norm:
            cleaned['invasion_status_by_park'] = is_by_park_norm

        return cleaned

    def endemism(self, row):
        """Processing endemism data (case-insensitive, avoids dupes)."""
        endemism_value = _safe_strip(self.get_row_value(row, ENDEMISM))
        if not endemism_value:
            return None
        try:
            endemism_obj, _ = Endemism.objects.get_or_create(
                name__iexact=endemism_value,
                defaults={'name': endemism_value}
            )
        except Endemism.MultipleObjectsReturned:
            endemism_obj = Endemism.objects.filter(
                name__iexact=endemism_value
            ).order_by('id').first()
        return endemism_obj

    def addendum(self, row):
        """
        Processing the addendum column (e.g. 'sensu lato', 's.l.').
        """
        addendum_value = _safe_strip(self.get_row_value(row, ADDENDUM))
        if not addendum_value:
            return ''
        return resolve_addendum_code(addendum_value)

    def strip_name_addendum(self, row):
        """
        Strip a trailing addendum qualifier (e.g. 's.l.')
        """
        detected = ''
        cleaned_row = row
        for key in (TAXON, SPECIES):
            raw = self.get_row_value(row, key)
            if not raw:
                continue
            clean_name, code = strip_addendum_from_name(str(raw))
            if not code:
                continue
            detected = code
            actual_key = key if key in row else self.all_keys.get(key.upper())
            if actual_key:
                if cleaned_row is row:
                    cleaned_row = dict(row)
                cleaned_row[actual_key] = clean_name
        return cleaned_row, detected

    def conservation_status(self, row, global_cons: bool = False):
        """Processing conservation status with graceful fallbacks."""
        national = False
        if global_cons:
            cons_status = self.get_row_value(row, CONSERVATION_STATUS) or self.get_row_value(row, CONSERVATION_STATUS_GLOBAL)
            if not cons_status:
                return None
        else:
            cons_status = self.get_row_value(row, CONSERVATION_STATUS_NATIONAL)
            national = True

        if not cons_status:
            return None

        key = str(cons_status).strip().lower()
        category = IUCN_CATEGORIES.get(key)
        if not category:
            return None

        try:
            iucn_status, _ = IUCNStatus.objects.get_or_create(
                category=category,
                national=national
            )
        except IUCNStatus.MultipleObjectsReturned:
            iucn_status = IUCNStatus.objects.filter(
                category=category,
                national=national
            ).order_by('id').first()
        return iucn_status

    def sanbi_national_status(self, row, column_key):
        """Return a national IUCNStatus for a SANBI-specific column."""
        cons_status = self.get_row_value(row, column_key)
        if not cons_status:
            return None
        key = str(cons_status).strip().lower()
        category = IUCN_CATEGORIES.get(key)
        if not category:
            return None
        try:
            iucn_status, _ = IUCNStatus.objects.get_or_create(
                category=category,
                national=True
            )
        except IUCNStatus.MultipleObjectsReturned:
            iucn_status = IUCNStatus.objects.filter(
                category=category,
                national=True
            ).order_by('id').first()
        return iucn_status

    def source_reference(self, row):
        source_reference_value = _safe_strip(self.get_row_value(row, REFERENCES))
        if not source_reference_value:
            return '', None

        source_reference = None

        # DOI?
        doi_pattern = r'^10\.\d{4,9}/[-._;()/:A-Z0-9]+$'
        is_doi = re.match(doi_pattern, source_reference_value, re.IGNORECASE) is not None
        if is_doi:
            entry = get_or_create_data_from_model(
                model=Entry,
                fields={'doi': source_reference_value},
                create=False
            )
            if not entry:
                doi_loader = DOILoader()
                try:
                    doi_loader.load_records(DOIs=[source_reference_value])
                    doi_loader.save_records()
                    entry = get_or_create_data_from_model(
                        Entry,
                        {'doi__iexact': source_reference_value},
                        create=False
                    )
                except (DOILoaderError, requests.exceptions.HTTPError) as e:
                    logger.warning('DOI fetch failed for %s: %s', source_reference_value, e)
                finally:
                    if not entry:
                        return f'Error fetching DOI: {source_reference_value}', None

            if entry and not source_reference:
                SourceReference.create_source_reference(
                    category='bibliography',
                    source_id=entry.id,
                    note=None
                )
                try:
                    source_reference, _ = SourceReferenceBibliography.objects.get_or_create(source=entry)
                except SourceReferenceBibliography.MultipleObjectsReturned:
                    source_reference = SourceReferenceBibliography.objects.filter(source=entry).order_by('id').first()
        else:
            # Unpublished string note
            source_reference = SourceReference.create_source_reference(
                category=None,
                source_id=None,
                note=source_reference_value
            )
        return '', source_reference

    def common_name(self, row):
        """Extract and process common names of a species row; never raises on duplicates."""
        common_name_value = self.get_row_value(row, COMMON_NAME)
        vernacular_lang = None
        if not common_name_value:
            common_name_value = self.get_row_value(row, VERNACULAR_NAME)
            vernacular_lang = self.get_row_value(row, VERNACULAR_NAME_LANG)
        else:
            vernacular_lang = 'eng'

        if not common_name_value:
            return None

        else:
            pass

        vernacular_names = []
        raw_str = str(common_name_value)
        parts = raw_str.split(';') if ';' in raw_str else raw_str.split(',')
        for raw in parts:
            raw = raw.strip()
            if not raw:
                continue
            m = re.match(r'^(.*?)(?:\s*\(([\w-]+)\))?$', raw)
            if not m:
                continue

            name = re.sub(r'\s+', ' ', (m.group(1) or '').strip())
            language = (m.group(2) or vernacular_lang or '').strip() or None
            vn = self._get_or_create_vernacular_singleton(name=name, language=language)
            vernacular_names.append(vn)

        return vernacular_names or None

    def origin(self, row):
        """
        Parse origin + invasion status.
        Returns: (TaxonOrigin instance | None, invasion_instance | None)
        """
        origin_value = _safe_strip(self.get_row_value(row, ORIGIN))
        invasion_category = _safe_strip(self.get_row_value(row, INVASION))
        if not invasion_category:
            invastion_category = _safe_strip(
                self.get_row_value(row, preferences.SiteSetting.invasion_label)
            )
        invasion_instance = None

        if invasion_category:
            invasion_instance, _ = Invasion.objects.get_or_create(category=invasion_category)

        if not origin_value:
            return None, invasion_instance

        if 'invasive' in origin_value.lower() and not invasion_category:
            invasion_instance, _ = Invasion.objects.get_or_create(category=origin_value)
            key = ORIGIN_CATEGORIES.get('non-native', '')
        else:
            key = ORIGIN_CATEGORIES.get(origin_value.lower(), '')

        if not key:
            return None, invasion_instance

        origin_instance = TaxonOrigin.objects.filter(origin_key=key).first()
        return origin_instance, invasion_instance

    def _specific_epithet(self, name: str) -> str:
        """Return specific epithet (2nd token) from a binomial/trinomial string."""
        if not name:
            return ''
        parts = _canon(name).split()
        return parts[1] if len(parts) >= 2 else ''

    def validate_parents(self, taxon, row):
        """
        Validate and (if needed) rebuild the parent chain using CSV hints.
        Works for Taxonomy and (optionally) proposal-like objects that have a 'parent' FK.
        """
        if taxon is None:
            return False, 'Missing taxon'

        if not hasattr(taxon, 'parent'):
            return False, "Object doesn't have a 'parent' field"

        rank_name = self.rank_name(taxon)
        if not rank_name or rank_name not in RANK_INDEX:
            return False, f"Rank '{rank_name or 'UNKNOWN'}' not recognized in the hierarchy."

        max_try = 15
        rank_index = RANK_INDEX[rank_name]

        cursor = taxon

        while max_try > 0 and rank_index > 0:
            max_try -= 1
            parent_rank_name = RANK_HIERARCHY[rank_index - 1]
            csv_parent_name = self.get_row_value(
                row, RANK_TITLE.get(parent_rank_name.upper(), parent_rank_name.capitalize())
            )

            if parent_rank_name == 'SPECIES' and csv_parent_name:
                genus_name = _safe_strip(self.get_row_value(row, 'Genus'))
                if genus_name and genus_name.lower() not in str(csv_parent_name).lower():
                    csv_parent_name = f'{genus_name} {csv_parent_name}'.strip()

            current_parent = getattr(cursor, 'parent', None)

            if current_parent:
                name_mismatch = (
                    current_parent.canonical_name.lower() != str(csv_parent_name or '').lower()
                )
                rank_mismatch = _safe_upper(current_parent.rank) != parent_rank_name
                if name_mismatch or rank_mismatch:
                    correct_parent = self.get_parent(row, parent_rank_name)
                    if correct_parent:
                        if hasattr(cursor, 'pk') and hasattr(correct_parent, 'pk') and cursor.pk and correct_parent.pk == cursor.pk:
                            return False, f"Circular parent reference detected for '{getattr(cursor, 'canonical_name', 'unknown')}'"
                        # Allow sub-ranks to have same name as parent non-sub rank
                        if hasattr(cursor, 'canonical_name') and hasattr(correct_parent, 'canonical_name') and \
                           hasattr(cursor, 'rank') and hasattr(correct_parent, 'rank') and \
                           _safe_strip(cursor.canonical_name).lower() == _safe_strip(correct_parent.canonical_name).lower():
                            cursor_rank = _safe_upper(cursor.rank) if cursor.rank else ''
                            parent_rank = _safe_upper(correct_parent.rank) if correct_parent.rank else ''
                            is_sub_to_nonsub = cursor_rank.startswith('SUB') and cursor_rank[3:] == parent_rank
                            if not is_sub_to_nonsub and cursor_rank != parent_rank:
                                return False, f"Parent '{correct_parent.canonical_name}' ({parent_rank}) cannot have the same name as '{cursor.canonical_name}' ({cursor_rank})"
                        if hasattr(cursor, 'parent'):
                            cursor.parent = correct_parent
                            try:
                                cursor.save(update_fields=['parent'])
                            except Exception:
                                cursor.save()
                        cursor = correct_parent
                    else:
                        logger.warning("Cannot resolve parent '%s' (%s) for '%s'",
                                       csv_parent_name, parent_rank_name,
                                       getattr(cursor, 'canonical_name', 'unknown'))
                        rank_index -= 1
                        continue
                else:
                    cursor = current_parent
            else:
                correct_parent = self.get_parent(row, parent_rank_name)
                if correct_parent:
                    if hasattr(cursor, 'pk') and hasattr(correct_parent, 'pk') and cursor.pk and correct_parent.pk == cursor.pk:
                        return False, f"Circular parent reference detected for '{getattr(cursor, 'canonical_name', 'unknown')}'"
                    # Allow sub-ranks to have same name as parent non-sub rank
                    if hasattr(cursor, 'canonical_name') and hasattr(correct_parent, 'canonical_name') and \
                       hasattr(cursor, 'rank') and hasattr(correct_parent, 'rank') and \
                       _safe_strip(cursor.canonical_name).lower() == _safe_strip(correct_parent.canonical_name).lower():
                        cursor_rank = _safe_upper(cursor.rank) if cursor.rank else ''
                        parent_rank = _safe_upper(correct_parent.rank) if correct_parent.rank else ''
                        is_sub_to_nonsub = cursor_rank.startswith('SUB') and cursor_rank[3:] == parent_rank
                        if not is_sub_to_nonsub and cursor_rank != parent_rank:
                            return False, f"Parent '{correct_parent.canonical_name}' ({parent_rank}) cannot have the same name as '{cursor.canonical_name}' ({cursor_rank})"
                    if hasattr(cursor, 'parent'):
                        cursor.parent = correct_parent
                        try:
                            cursor.save(update_fields=['parent'])
                        except Exception:
                            cursor.save()
                    cursor = correct_parent
                else:
                    logger.warning("Cannot resolve parent '%s' (%s) for '%s'",
                                   csv_parent_name, parent_rank_name,
                                   getattr(cursor, 'canonical_name', 'unknown'))

            rank_index -= 1

        logger.debug("Parent validation finished for '%s'.",
                     getattr(taxon, 'canonical_name', 'unknown'))
        return True, ''

    def get_taxonomy(self, taxon_name, scientific_name, rank, row=None):
        """
        Find or create a taxonomy by canonical name + rank, with GBIF fallback.
        """
        taxon_data = Taxonomy.objects.filter(
            canonical_name__iexact=taxon_name,
            rank=rank
        )
        if not taxon_data.exists():
            classifiers = {}
            if row:
                csv_genus = _safe_strip(self.get_row_value(row, GENUS))
                if csv_genus:
                    classifiers['genus'] = csv_genus

                for classifier_rank in ['kingdom', 'phylum', 'class', 'order', 'family']:
                    csv_value = _safe_strip(self.get_row_value(row, classifier_rank.capitalize()))
                    if csv_value:
                        if classifier_rank == 'class':
                            classifiers['class_name'] = csv_value
                        else:
                            classifiers[classifier_rank] = csv_value

            taxon = fetch_all_species_from_gbif(
                species=taxon_name,
                taxonomic_rank=rank,
                fetch_children=False,
                fetch_vernacular_names=False,
                use_name_lookup=True if classifiers else False,
                preserve_taxonomic_status=is_fada_site(),
                **classifiers
            )
            if taxon:
                if (
                        taxon.rank == rank.upper() and
                        taxon.canonical_name and
                        taxon.canonical_name.lower() == taxon_name.lower()
                ):
                    if taxon_name.lower() not in (taxon.scientific_name or '').lower():
                        taxon.scientific_name = scientific_name
                        taxon.legacy_canonical_name = taxon_name
                        taxon.canonical_name = taxon_name
                        taxon.gbif_key = None
                        taxon.gbif_data = {}
                    taxon.save()
                else:
                    taxon = None
            else:
                taxon, _created = Taxonomy.objects.get_or_create(
                    canonical_name=taxon_name,
                    scientific_name=scientific_name,
                    legacy_canonical_name=taxon_name,
                    rank=rank.upper()
                )
        else:
            taxon = taxon_data.first()
        return taxon

    def get_parent(self, row, current_rank=GENUS):
        if not current_rank:
            return None

        taxon_name = self.get_row_value(row, current_rank)
        if not taxon_name:
            return None
        taxon_name = str(taxon_name).strip()

        # SPECIES: ensure Genus + epithet
        if current_rank == SPECIES:
            genus_name = _safe_strip(self.get_row_value(row, GENUS))
            if genus_name and genus_name.lower() not in taxon_name.lower():
                taxon_name = f'{genus_name} {taxon_name}'

        if _safe_upper(current_rank) == 'SUBGENUS':
            genus_name = _safe_strip(self.get_row_value(row, GENUS))
            if genus_name and not taxon_name.startswith(genus_name):
                genus_cap = genus_name[:1].upper() + genus_name[1:].lower()
                taxon_name = f'{genus_cap} ({taxon_name})'

        if current_rank == VARIETY:
            genus_name = _safe_strip(self.get_row_value(row, GENUS))
            species_name = _safe_strip(self.get_row_value(row, SPECIES))
            if species_name and species_name.lower() not in taxon_name.lower():
                taxon_name = f'{species_name} {taxon_name}'
            if genus_name and genus_name.lower() not in taxon_name.lower():
                taxon_name = f'{genus_name} {taxon_name}'

        taxon = self.get_taxonomy(
            taxon_name,
            taxon_name,
            _safe_upper(current_rank),
            row=row
        )
        # If we already have a parent or reached KINGDOM, stop.
        if taxon.parent or _safe_upper(taxon.rank) == 'KINGDOM':
            return taxon

        # Try to climb by using CSV hints
        climb_guard = 0
        rank_cursor = current_rank
        while climb_guard < 10:
            climb_guard += 1
            parent_rank_name = parent_rank(rank_cursor)
            if not parent_rank_name:
                break
            parent = self.get_parent(row, parent_rank_name)
            if parent:
                # Check for literal circular reference
                if taxon.pk and parent.pk == taxon.pk:
                    logger.error(f"Circular parent reference detected for '{taxon.canonical_name}' - cannot be its own parent")
                    break
                # Allow sub-ranks to have same name as parent non-sub rank
                if _safe_strip(taxon.canonical_name).lower() == _safe_strip(parent.canonical_name).lower():
                    taxon_rank = _safe_upper(taxon.rank) if taxon.rank else ''
                    parent_rank_val = _safe_upper(parent.rank) if parent.rank else ''
                    is_sub_to_nonsub = taxon_rank.startswith('SUB') and taxon_rank[3:] == parent_rank_val
                    if not is_sub_to_nonsub and taxon_rank != parent_rank_val:
                        logger.error(f"Parent '{parent.canonical_name}' ({parent_rank_val}) cannot have the same name as '{taxon.canonical_name}' ({taxon_rank})")
                        break
                taxon.parent = parent
                taxon.save()
                break
            rank_cursor = parent_rank_name

        return taxon

    def _find_accepted_taxon(self, accepted_name, own_name=''):
        """
        Look up the accepted taxon by name. A synonym can share its name with
        its accepted taxon (and a name can have several records), so prefer
        accepted, then doubtful, records over synonyms.
        """
        candidates = Taxonomy.objects.filter(canonical_name__iexact=accepted_name)
        priority = {'ACCEPTED': 0, 'DOUBTFUL': 1}
        return sorted(
            candidates,
            key=lambda t: (priority.get(_safe_upper(t.taxonomic_status), 2), t.pk)
        )[0] if candidates.exists() else None

    def synonym_key(self, field_key):
        return f'{SYNONYM} {field_key}'

    def process_data(self, row, taxon_group: TaxonGroup, harvest_synonyms: bool = False):
        """Process a single CSV row."""
        # Rebuilt for every row on the instance: a class-level mapping would be
        # shared across uploads and keep another CSV's header casing.
        self.all_keys = {key.upper(): key for key in row.keys()}

        row, name_addendum_code = self.strip_name_addendum(row)

        auto_validate = preferences.SiteSetting.auto_validate_taxa_on_upload
        use_proposal = not auto_validate

        taxonomic_status = _safe_strip(self.get_row_value(row, TAXONOMIC_STATUS))
        # Doubtful taxa are treated like accepted taxa: they keep their own
        # parent hierarchy and do not need an accepted taxon. Only synonyms are
        # detached from parents and resolved to an accepted taxon.
        is_synonym = 'synonym' in (taxonomic_status or '').lower().strip()

        taxon_name = _safe_strip(self.get_row_value(row, TAXON))
        csv_taxon = taxon_name

        should_fetch_from_gbif = True

        accepted_taxon = None

        # Rank
        rank = self.get_row_value(row, TAXON_RANK)
        rank = RANK_TITLE.get(_safe_upper(rank), str(rank).capitalize() if rank else '')
        if rank.startswith('Sub'):
            rank = 'Sub' + rank[len('sub'):].capitalize()

        if not rank:
            rank = self.get_row_value(row, 'Taxon rank')
        if not rank:
            self.handle_error(row=row, message='Missing taxon rank')
            return

        subgenus = ''
        is_species = 'species' in rank.lower()
        if is_species:
            subgenus = _safe_strip(self.get_row_value(row, SUBGENUS))

        # Subgenus species are not fetched by name from GBIF (GBIF doesn't
        # distinguish subgenus in name lookups), but synonyms still need GBIF
        # to resolve acceptedKey, so allow fetching for them.
        if is_species and subgenus and not is_synonym:
            should_fetch_from_gbif = False

        # on_gbif flag
        raw_on_gbif = self.get_row_value(row, ON_GBIF)
        if raw_on_gbif is None:
            on_gbif = False if is_fada_site() else True
        else:
            on_gbif = 'yes' in raw_on_gbif.lower()

        if not taxon_name:
            if 'species' in str(rank).lower():
                taxon_name = self._compose_species_name(row, rank=rank)
            else:
                taxon_name = _safe_strip(
                    self.get_row_value(
                        row, RANK_TITLE.get(_safe_upper(rank), str(rank).capitalize())))

        if rank == SUBSPECIES:
            sub_species_name = _safe_strip(self.get_row_value(row, SUBSPECIES))
            if (sub_species_name
                    and not _has_infraspecific_epithet(taxon_name, sub_species_name)
                    and not sub_species_name[0].isupper()):
                taxon_name = f'{taxon_name} {sub_species_name}'

        if csv_taxon:
            # For species-like ranks, use the subgenus-aware composed form so
            # that _choose_taxon_display_name prefers "Genus (Sub) epithet"
            # over the plain csv_taxon when a SubGenus column is present.
            composed_taxon = (
                self._compose_species_name(row, rank=rank) if is_species else taxon_name
            )
            taxon_name = self._choose_taxon_display_name(
                row=row,
                rank=rank,
                taxonomic_status=taxonomic_status,
                csv_taxon=csv_taxon,
                composed_taxon=composed_taxon
            )

        if not taxon_name:
            self.handle_error(row=row, message='Missing Taxon value')
            return

        # COL id (Catalogue of Life)
        # GBIF links now point at COL taxa (gbif.org/taxon/<col_id>); the legacy
        # gbif.org/species/<gbif_key> form is no longer accepted as upload input.
        col_id = None
        if on_gbif:
            gbif_link = self.get_row_value(row, GBIF_LINK) or self.get_row_value(row, GBIF_URL)
            if gbif_link:
                link_str = str(gbif_link).rstrip('/')
                last = link_str.split('/')[-1]
                last = last[:-2] if last.endswith('.0') else last
                if '/species/' in link_str.lower():
                    self.handle_error(
                        row=row,
                        message=(
                            f"GBIF key '{last}' is not accepted; provide a Catalogue of "
                            f"Life link instead (e.g. gbif.org/taxon/{last})."
                        )
                    )
                    return
                col_id = last

        # For FADA sites, check if a species with this COL id already exists
        # If it has a different rank and taxon name, remove the COL id from input
        if col_id and is_fada_site():
            existing_taxonomy = Taxonomy.objects.filter(col_id=col_id).first()
            if existing_taxonomy:
                existing_rank = _safe_upper(existing_taxonomy.rank) if existing_taxonomy.rank else ''
                input_rank = _safe_upper(rank) if rank else ''
                existing_name = _canon(existing_taxonomy.canonical_name) if existing_taxonomy.canonical_name else ''
                input_name = _canon(taxon_name) if taxon_name else ''
                if existing_rank != input_rank and existing_name != input_name:
                    logger.info(
                        "FADA: COL id %s already exists with different rank (%s vs %s) "
                        "and name (%s vs %s); removing COL id from input",
                        col_id, existing_rank, input_rank,
                        existing_taxonomy.canonical_name, taxon_name
                    )
                    col_id = None

        accepted_genus_mismatch = False

        if col_id:
            try:
                col_rec = get_species_by_col_id(col_id)
            except requests.RequestException as e:
                logger.warning('COL lookup failed for id %s: %s', col_id, e)
                self.handle_error(
                    row=row,
                    message=network_error_message(e, f"COL id {col_id}"))
                return
            except Exception as e:
                logger.exception('COL lookup failed for id %s', col_id)
                self.handle_error(
                    row=row,
                    message=f"COL lookup failed for id {col_id}: {e}")
                return

            col_usage = (col_rec or {}).get("usage") or {}

            if not col_rec or not isinstance(col_rec, dict) or not col_usage.get("key"):
                self.handle_error(
                    row=row,
                    message=f"COL record not found or invalid for id {col_id}; ignoring provided id.")
                return
            else:
                expected_rank = _safe_upper(rank)
                col_rank = _safe_upper(col_usage.get("rank"))
                # For FADA sites, skip rank mismatch validation
                if expected_rank and col_rank and col_rank != expected_rank and not is_fada_site():
                    self.handle_error(
                        row=row,
                        message=(
                            f'COL id {col_id} rank mismatch: expected {expected_rank}, '
                            f'got {col_rank}.'
                        )
                    )
                    return
                else:
                    if expected_rank.lower() == 'species' and 'synonym' not in (taxonomic_status or '').lower():
                        expected_name = self._compose_species_name(row)
                    else:
                        expected_name = taxon_name

                    col_canonical = col_usage.get("canonicalName") or col_usage.get("name") or ""
                    canon_expected = _canon(expected_name) if expected_name else ""
                    canon_col = _canon(col_canonical) if col_canonical else ""

                    norm_expected = _norm_taxon_for_similarity(expected_name) if expected_name else ""
                    norm_col = _norm_taxon_for_similarity(col_canonical) if col_canonical else ""

                    ratio = 1.0 if not norm_expected or not norm_col else max(
                        difflib.SequenceMatcher(None, canon_expected, canon_col).ratio(),
                        difflib.SequenceMatcher(None, norm_expected, norm_col).ratio(),
                    )

                    csv_genus = _safe_strip(self.get_row_value(row, GENUS)) or ""
                    col_genus = ""
                    for entry in (col_rec or {}).get("classification") or []:
                        if _safe_upper(entry.get("rank")) == "GENUS":
                            col_genus = _safe_strip(entry.get("name"))
                            break
                    # For a synonym the classification is that of the accepted
                    # name, so its genus can differ from the synonym's own genus
                    col_genera = {
                        _canon(g) for g in (
                            col_genus, _safe_strip(col_usage.get("genericName"))
                        ) if g
                    }

                    # Handle genus mismatch more gracefully if the specific epithet matches
                    # For FADA sites, keep csv_genus even if there's a mismatch
                    genus_mismatch = (
                        rank.lower() != 'genus' and csv_genus and col_genera and
                        _canon(csv_genus) not in col_genera
                    )
                    if genus_mismatch and not is_fada_site():
                        csv_ep = self._specific_epithet(expected_name) or self._specific_epithet(taxon_name) or _canon(_safe_strip(self.get_row_value(row, SPECIES)))
                        col_ep = self._specific_epithet(col_canonical)
                        if csv_ep and col_ep and csv_ep == col_ep:
                            accepted_genus_mismatch = True
                            if isinstance(row, dict):
                                row["_gbif_genus_mismatch"] = {
                                    "csv_genus": csv_genus,
                                    "gbif_genus": col_genus,
                                    "col_id": col_id,
                                    "gbif_canonical": col_canonical,
                                }
                        else:
                            self.handle_error(
                                row=row,
                                message=(
                                    f"COL id {col_id}: genus mismatch '{csv_genus}' vs '{col_genus}' "
                                    f"and epithet differs; cannot safely reconcile."
                                ),
                            )
                            return

                    # For FADA sites, skip name similarity validation
                    if ratio < NAME_SIM_THRESHOLD and not is_fada_site():
                        self.handle_error(
                            row=row,
                            message=(
                                f"COL id {col_id}: name mismatch (similarity={ratio:.2f} < {NAME_SIM_THRESHOLD}). "
                                f"Expected '{expected_name}'; COL '{col_canonical}'."
                            ),
                        )
                        return

        # FADA id (integer part)
        fada_id = self.get_row_value(row, FADA_ID)

        # Synonyms always resolve to an accepted taxon. Doubtful taxa keep their
        # own parent hierarchy but may also name an accepted taxon.
        accepted_taxon_val = _safe_strip(self.get_row_value(row, ACCEPTED_TAXON))
        if accepted_taxon_val:
            accepted_taxon = self._find_accepted_taxon(accepted_taxon_val, taxon_name)
            if not accepted_taxon:
                self.handle_error(row=row, message=f'Accepted taxon not found: {accepted_taxon_val}')
                return

        authors = _safe_strip(self.get_row_value(row, AUTHORS))

        species_group = self.get_row_value(row, SPECIES_GROUP)
        if species_group:
            species_group, _ = SpeciesGroup.objects.get_or_create(name=species_group)

        # Scientific name + authorship
        if SCIENTIFIC_NAME in row:
            scientific_name = _safe_strip(self.get_row_value(row, SCIENTIFIC_NAME) or taxon_name)
        else:
            scientific_name = taxon_name

        if authors and authors not in scientific_name:
            scientific_name = f'{scientific_name} {authors}'.strip()

        # Parent check: parent must not have same name as the taxon
        # Exception: sub-ranks can have the same name as their parent non-sub rank
        if not is_synonym:
            parent = self.get_parent(row, parent_rank(rank))
            if parent:
                current_rank_upper = _safe_upper(rank)
                parent_rank_upper = _safe_upper(parent.rank) if parent.rank else ''

                # Check if parent and current taxon have the same name and rank
                if _safe_strip(parent.canonical_name) == taxon_name and current_rank_upper == parent_rank_upper:
                    self.handle_error(
                        row=row,
                        message='Taxonomy cannot be its own parent (same name and rank)')
                    return

                # Check if parent has same name but different rank (allowed for sub-ranks)
                if _safe_strip(parent.canonical_name) == taxon_name:
                    is_sub_to_nonsub = (
                        current_rank_upper.startswith('SUB') and
                        current_rank_upper[3:] == parent_rank_upper
                    )
                    if not is_sub_to_nonsub:
                        self.handle_error(
                            row=row,
                            message='Parent cannot have the same name as the taxon')
                        return
        else:
            parent = None

        # Resolve existing taxa (by col_id, fada, or canonical)
        taxa = Taxonomy.objects.none()
        taxa_found_by_id = False

        if col_id:
            taxa = Taxonomy.objects.filter(col_id=col_id)
        if not taxa and fada_id:
            taxa = Taxonomy.objects.filter(fada_id=fada_id)
            taxa_found_by_id = taxa.exists()
        if not taxa:
            taxa = Taxonomy.objects.filter(canonical_name__iexact=taxon_name)
            # Homonymy guard: taxa can share a canonical name but belong to
            # different authors (e.g. Epeorus soldani (Braasch, 1979) vs.
            # Epeorus soldani Nguyen & Bae, 2004).
            # Or have different subgenus
            if taxa.exists() and authors:
                stripped_authors = authors.strip('()').strip()
                taxa_by_author = taxa.filter(author__iexact=authors)
                if not taxa_by_author.exists():
                    taxa_by_author = taxa.filter(author__iexact=stripped_authors)
                if taxa_by_author.exists():
                    # Exact author match, use this record.
                    taxa = taxa_by_author
                    logger.debug(
                        'Homonymy resolved for %r: matched by author %r',
                        taxon_name, authors,
                    )
                else:
                    logger.info(
                        'Homonymy: %r (author %r) does not match any existing '
                        'record — will create a new taxon.',
                        taxon_name, authors,
                    )
                    taxa = Taxonomy.objects.none()

        proposal = None
        new_taxon = False
        rejected_taxon_ids = set()

        try:
            taxonomy = None

            common_name_objs = self.common_name(row)
            should_fetch_vernacular_names = common_name_objs is None

            if taxa.exists():
                if is_species and subgenus and not taxa_found_by_id:
                    taxa_with_subgenus = taxa.filter(
                        subgenus__canonical_name__iexact=subgenus
                    )
                    if taxa_with_subgenus.exists():
                        taxa = taxa_with_subgenus
                    elif is_synonym:
                        # A synonym may share a canonical name with an accepted taxon
                        # of a different subgenus. Only fall back to a subgenus-less
                        # record if it is itself a previously imported synonym lacking
                        # this data - never match onto an accepted taxon (a distinct
                        # taxonomic concept) just because it has no subgenus set.
                        taxa = taxa.filter(
                            subgenus__isnull=True,
                            taxonomic_status__iexact='SYNONYM',
                        )
                    else:
                        taxa = taxa_with_subgenus  # empty — new taxon will be created
                taxa_same_rank = taxa.filter(rank=_safe_upper(rank))

                if taxa_same_rank.exists():
                    candidate = taxa_same_rank.first()
                    candidate_author = (candidate.author or '').strip('()').strip().lower()
                    csv_author = authors.strip('()').strip().lower() if authors else ''
                    author_conflict = (
                        csv_author and candidate_author and
                        candidate_author != csv_author
                    )
                    candidate_status = (candidate.taxonomic_status or '').strip().upper()
                    csv_status = (taxonomic_status or '').strip().upper()
                    status_conflict = (
                        csv_status and candidate_status and
                        candidate_status != csv_status
                    )
                    candidate_fada_id = (candidate.fada_id or '').strip()
                    csv_fada_id = (fada_id or '').strip()
                    # FADA ID is a unique identifier: if both sides have one and they
                    # differ, this is a different taxonomic concept (e.g. an accepted
                    # taxon and its synonym sharing the same name), never the same taxon.
                    fada_id_conflict = (
                        csv_fada_id and candidate_fada_id and
                        candidate_fada_id != csv_fada_id
                    )
                    if author_conflict or fada_id_conflict or (csv_author and status_conflict and not candidate_author):
                        logger.info(
                            'Homonymy at assignment: %r candidate has '
                            'author=%r status=%r fada_id=%r but CSV has '
                            'author=%r status=%r fada_id=%r - will create a new taxon.',
                            taxon_name, candidate.author, candidate_status, candidate_fada_id,
                            authors, csv_status, csv_fada_id,
                        )
                        rejected_taxon_ids.add(candidate.id)
                    else:
                        taxonomy = candidate
                        logger.debug('%s already in the system', taxon_name)

                        if is_synonym and taxonomy.parent:
                            taxonomy.parent = None
                elif taxa.exists():
                    taxonomy = taxa.first()
                    if fada_id and taxonomy.fada_id != fada_id:
                        # New taxon
                        if taxonomy.fada_id:
                            rejected_taxon_ids.add(taxonomy.id)
                        taxonomy = None
                        logger.debug(
                            '%s exists with different rank, treating as new taxon',
                            taxon_name)
                    else:
                        taxonomy.rank = _safe_upper(rank)

            # The COL id belongs to a taxon this row was just rejected from:
            # fetching by it would return and overwrite that taxon.
            col_id_taken = bool(
                not taxonomy and col_id and rejected_taxon_ids and
                Taxonomy.objects.filter(
                    id__in=rejected_taxon_ids, col_id=col_id).exists()
            )
            if col_id_taken:
                logger.info(
                    'COL id %s already belongs to a different taxon than %r; '
                    'not fetching by it.', col_id, taxon_name,
                )

            if not taxonomy and col_id and should_fetch_from_gbif and not col_id_taken:
                taxonomy = fetch_all_species_from_gbif(
                    col_id=col_id,
                    taxonomic_rank=rank,
                    fetch_vernacular_names=should_fetch_vernacular_names,
                    is_synonym=is_synonym,
                    preserve_taxonomic_status=is_fada_site(),
                )
                if taxonomy and taxonomy.id in rejected_taxon_ids:
                    taxonomy = None
                if taxonomy:
                    new_taxon = True
                    # Ensure synonyms don't have parents
                    if is_synonym and taxonomy.parent:
                        taxonomy.parent = None

            if not taxonomy and on_gbif and should_fetch_from_gbif:
                # Build classifiers from CSV to ensure we match the correct taxon
                classifiers = {}
                csv_genus = _safe_strip(self.get_row_value(row, GENUS))
                if csv_genus:
                    classifiers['genus'] = csv_genus

                # Add other taxonomic classifiers if available
                for classifier_rank in ['kingdom', 'phylum', 'class', 'order', 'family']:
                    csv_value = _safe_strip(self.get_row_value(row, classifier_rank.capitalize()))
                    if csv_value:
                        if classifier_rank == 'class':
                            classifiers['class_name'] = csv_value
                        else:
                            classifiers[classifier_rank] = csv_value

                taxonomy = fetch_all_species_from_gbif(
                    species=taxon_name,
                    taxonomic_rank=rank,
                    fetch_children=False,
                    fetch_vernacular_names=should_fetch_vernacular_names,
                    use_name_lookup=True,
                    is_synonym=is_synonym,
                    preserve_taxonomic_status=is_fada_site(),
                    **classifiers
                )
                if taxonomy and taxonomy.id in rejected_taxon_ids:
                    taxonomy = None
                if taxonomy:
                    new_taxon = True
                    # Ensure synonyms don't have parents
                    if is_synonym and taxonomy.parent:
                        taxonomy.parent = None

            # Ensure we have a taxonomy; if GBIF didn't return, construct one with a valid parent
            if not taxonomy:
                # Climb until we find a CSV-provided ancestor
                max_try = 10
                current_try = 0
                parent_name = parent_rank(rank)
                while not self.get_row_value(row, parent_name) and parent_name != KINGDOM and current_try < max_try:
                    current_try += 1
                    parent_name = parent_rank(parent_name)

                if not is_synonym:
                    parent = self.get_parent(row, parent_name)
                    if not parent:
                        self.handle_error(row=row, message='Data not found from GBIF for this taxon and its parents')
                        return
                else:
                    # Synonyms should not have a parent
                    parent = None
                new_taxon = True
                taxon_fields = dict(
                    scientific_name=scientific_name,
                    canonical_name=taxon_name,
                    rank=TaxonomicRank[_safe_upper(rank)].name,
                    parent=parent,
                    taxonomic_status=taxonomic_status.upper()
                )
                taxonomy, _created2 = Taxonomy.objects.get_or_create(**taxon_fields)
                if taxonomy.id in rejected_taxon_ids:
                    # Same name/author/status as a rejected taxon (e.g. it only
                    # differs by subgenus or FADA ID) - never merge into it.
                    taxonomy = Taxonomy.objects.create(**taxon_fields)
            if is_species and subgenus:
                genus_for_sg = _safe_strip(self.get_row_value(row, GENUS))
                bare_sg = _bare_subgenus(subgenus, genus_for_sg)
                subgenus_canonical = (
                    f'{genus_for_sg[:1].upper() + genus_for_sg[1:].lower()} ({bare_sg})'
                    if genus_for_sg else bare_sg
                )
                subgenus_taxon = Taxonomy.objects.filter(
                    canonical_name=subgenus_canonical,
                    rank=TaxonomicRank.SUBGENUS.name
                )
                if not subgenus_taxon.exists():
                    subgenus_taxon = Taxonomy.objects.filter(
                        canonical_name=bare_sg,
                        rank=TaxonomicRank.SUBGENUS.name
                    )
                if not subgenus_taxon.exists():
                    genus_obj = Taxonomy.objects.filter(
                        canonical_name=genus_for_sg,
                        rank=TaxonomicRank.GENUS.name,
                    ).first() if genus_for_sg else None
                    subgenus_taxon, _created3 = Taxonomy.objects.get_or_create(
                        canonical_name=subgenus_canonical,
                        rank=TaxonomicRank.SUBGENUS.name,
                        defaults={
                            'scientific_name': subgenus_canonical,
                            'parent': genus_obj,
                        }
                    )
                else:
                    subgenus_taxon = subgenus_taxon.first()
                taxonomy.subgenus = subgenus_taxon

            # Backfill parent and author if missing (skip for synonyms)
            if taxonomy and not taxonomy.parent and not is_synonym:
                # Ensure taxonomy is not its own parent (check by pk if both are saved)
                if parent and taxonomy.pk and parent.pk == taxonomy.pk:
                    self.handle_error(row=row, message='Taxonomy cannot be its own parent')
                    return
                # Allow sub-ranks to have same name as parent non-sub rank (e.g., subgenus can have same name as genus)
                if parent and _safe_strip(taxonomy.canonical_name).lower() == _safe_strip(parent.canonical_name).lower():
                    taxonomy_rank = _safe_upper(taxonomy.rank) if taxonomy.rank else ''
                    parent_rank_val = _safe_upper(parent.rank) if parent.rank else ''
                    is_sub_to_nonsub = taxonomy_rank.startswith('SUB') and taxonomy_rank[3:] == parent_rank_val
                    if not is_sub_to_nonsub and taxonomy_rank != parent_rank_val:
                        self.handle_error(row=row, message=f"Parent '{parent.canonical_name}' ({parent_rank_val}) "
                                                           f"cannot have the same name as taxonomy '{taxonomy.canonical_name}' "
                                                           f"({taxonomy_rank})")
                        return
                taxonomy.parent = parent

            if on_gbif and taxonomy and not _safe_strip(getattr(taxonomy, 'author', '')):
                csv_kingdom = _safe_strip(self.get_row_value(row, KINGDOM))
                refreshed = fetch_all_species_from_gbif(
                    species=taxon_name,
                    taxonomic_rank=rank,
                    fetch_children=False,
                    fetch_vernacular_names=should_fetch_vernacular_names,
                    use_name_lookup=bool(csv_kingdom),
                    is_synonym=is_synonym,
                    preserve_taxonomic_status=is_fada_site(),
                    **({'kingdom': csv_kingdom} if csv_kingdom else {})
                )
                if refreshed and refreshed.id in rejected_taxon_ids:
                    refreshed = None
                taxonomy = refreshed or taxonomy

                # Ensure synonyms don't have parents after refresh
                if is_synonym and taxonomy.parent:
                    taxonomy.parent = None

                # For FADA sites, ensure CSV taxonomic_status is always preserved after GBIF refresh
                if is_fada_site() and taxonomic_status and taxonomy.taxonomic_status != taxonomic_status.upper():
                    taxonomy.taxonomic_status = taxonomic_status.upper()
                    taxonomy.save()

            # Create proposal only once taxonomy exists and we know we need it
            if use_proposal:
                proposal = create_taxon_proposal(taxonomy, taxon_group)

            # Merge legacy canonical names
            legacy_canonical_name = (taxonomy.legacy_canonical_name or '').replace('\\xa0', '')
            if FORMER_SPECIES_NAME in row:
                former_species_name = _safe_strip(self.get_row_value(row, FORMER_SPECIES_NAME))
                if former_species_name:
                    former_species_name = former_species_name[:500]
                    if former_species_name not in legacy_canonical_name:
                        legacy_canonical_name = f'{legacy_canonical_name};{former_species_name}' if legacy_canonical_name else former_species_name

            self._update_taxon_and_proposal(
                taxonomy, proposal, use_proposal, new_taxon,
                'legacy_canonical_name', legacy_canonical_name[:700]
            )

            # Validate parents for accepted taxon
            if not is_synonym:
                ok, message = self.validate_parents(taxon=taxonomy, row=row)
                if not ok:
                    self.handle_error(row=row, message=message)
                    return

            # Only set proposal parent for accepted/doubtful taxa (not synonyms)
            if use_proposal and proposal and not is_synonym:
                # Ensure the taxon is not its own parent. (Proposals live in a
                # separate table, so their pk must not be compared to a parent's.)
                if taxonomy.parent and taxonomy.pk and taxonomy.parent.pk == taxonomy.pk:
                    self.handle_error(row=row, message='Proposal cannot be its own parent')
                    return
                # Allow sub-ranks to have same name as parent non-sub rank (e.g., subgenus can have same name as genus)
                if taxonomy.parent and hasattr(proposal, 'canonical_name') and hasattr(taxonomy.parent, 'canonical_name'):
                    if _safe_strip(proposal.canonical_name).lower() == _safe_strip(taxonomy.parent.canonical_name).lower():
                        proposal_rank = _safe_upper(proposal.rank) if hasattr(proposal, 'rank') and proposal.rank else ''
                        parent_rank_val = _safe_upper(taxonomy.parent.rank) if taxonomy.parent.rank else ''
                        is_sub_to_nonsub = proposal_rank.startswith('SUB') and proposal_rank[3:] == parent_rank_val
                        if not is_sub_to_nonsub and proposal_rank != parent_rank_val:
                            self.handle_error(row=row, message=f"Parent '{taxonomy.parent.canonical_name}' ({parent_rank_val}) cannot have the same name as proposal '{proposal.canonical_name}' ({proposal_rank})")
                            return
                proposal.parent = taxonomy.parent

            # Endemism
            endemism_obj = self.endemism(row)
            has_endemism_column = ENDEMISM.upper() in self.all_keys
            clear_endemism = has_endemism_column and not endemism_obj
            if has_endemism_column:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'endemism', endemism_obj)

            # Addendum (e.g. 'sensu lato') - explicit column wins, else fall
            # back to a qualifier embedded in the taxon name (e.g. 's.l.');
            # unrecognised values are ignored.
            addendum_code = self.addendum(row) or name_addendum_code
            if addendum_code:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'addendum', addendum_code)

            iucn_status = self.conservation_status(row, True)
            if iucn_status:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'iucn_status', iucn_status)

            national_cons_status = self.conservation_status(row, False)
            if national_cons_status:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon,
                                                'national_conservation_status', national_cons_status)

            sanbi_2026_redlist = self.sanbi_national_status(row, SANBI_2026_REDLIST)
            if sanbi_2026_redlist and taxonomy and taxonomy.pk:
                TaxonNationalConservationAssessment.objects.update_or_create(
                    taxonomy=taxonomy,
                    assessment_label=SANBI_2026_REDLIST,
                    defaults={'iucn_status': sanbi_2026_redlist},
                )

            sanbi_2016 = self.sanbi_national_status(row, SANBI_2016_BACKCAST)
            if sanbi_2016 and taxonomy and taxonomy.pk:
                TaxonNationalConservationAssessment.objects.update_or_create(
                    taxonomy=taxonomy,
                    assessment_label=SANBI_2016_BACKCAST,
                    defaults={'iucn_status': sanbi_2016},
                )

            # Include in RLI
            include_in_rli_val = self.get_row_value(row, INLCUDE_IN_RLI)
            if include_in_rli_val is not None:
                include_in_rli = str(include_in_rli_val).strip().lower() in ('yes', '1', 'true')
                self._update_taxon_and_proposal(
                    taxonomy, proposal, use_proposal, new_taxon, 'include_in_rli', include_in_rli)

            # References
            msg, reference = self.source_reference(row)
            if msg and not reference:
                self.handle_error(row=row, message=msg)
                return
            if reference:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'source_reference', reference)

            # Common names
            if common_name_objs:
                if new_taxon or not use_proposal:
                    taxonomy.vernacular_names.clear()
                    for vn in common_name_objs:
                        taxonomy.vernacular_names.add(vn)
                if use_proposal and proposal:
                    proposal.vernacular_names.clear()
                    for vn in common_name_objs:
                        proposal.vernacular_names.add(vn)
            else:
                if taxonomy and taxonomy.gbif_key:
                    if new_taxon or not use_proposal:
                        fetch_gbif_vernacular_names(taxonomy)
                    if use_proposal and proposal:
                        fetch_gbif_vernacular_names(proposal)

            # Origin / invasion
            origin_data, invasion = self.origin(row)
            if origin_data:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'origin', origin_data)
            if invasion:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'invasion', invasion)

            # SpeciesGroup
            if species_group:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'species_group', species_group)

            if fada_id:
                if taxonomy.fada_id and taxonomy.fada_id != fada_id and not new_taxon:
                    # taxonomy is an existing, matched record with its own FADA ID.
                    # Refuse to overwrite a differing identifier here - the matching
                    # logic above should not have merged into this record if the
                    # CSV row is really a different taxonomic concept.
                    logger.warning(
                        'Not overwriting fada_id %r on existing taxon %r with '
                        'conflicting CSV fada_id %r.',
                        taxonomy.fada_id, taxon_name, fada_id,
                    )
                else:
                    taxonomy.fada_id = fada_id
                    if use_proposal and proposal is not None:
                        proposal.fada_id = fada_id

            if col_id and Taxonomy.objects.filter(col_id=col_id).exclude(id=taxonomy.id).exists():
                logger.warning(
                    'COL id %s already belongs to another taxon; not assigning '
                    'it to %r.', col_id, taxon_name,
                )
            elif col_id:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'col_id', col_id)

            # Tags + biographic distributions
            if new_taxon or not use_proposal:
                taxonomy.tags.clear()
                taxonomy.biographic_distributions.clear()
            if use_proposal and proposal:
                proposal.tags.clear()
                proposal.biographic_distributions.clear()

            for key in row:
                row_value = self.get_row_value(row, key)
                val_norm = _safe_strip(row_value)
                if val_norm and (val_norm == '?' or _as_truthy(val_norm)):
                    tag_label = _norm_key_label(key)
                    if any(tag_label.lower() == bd.lower() for bd in BIOGRAPHIC_DISTRIBUTIONS):
                        doubtful = (val_norm == '?')
                        taxon_tag, _ = TaxonTag.objects.get_or_create(
                            name=tag_label, doubtful=doubtful
                        )
                        if new_taxon or not use_proposal:
                            taxonomy.biographic_distributions.add(taxon_tag)
                        if use_proposal and proposal:
                            proposal.biographic_distributions.add(taxon_tag)
                    elif val_norm != '?':
                        if new_taxon or not use_proposal:
                            taxonomy.tags.add(tag_label)
                        if use_proposal and proposal:
                            proposal.tags.add(tag_label)

            cleaned_additional_data = self._clean_additional_data(row)
            if clear_endemism and use_proposal:
                # approve() ignores an empty endemism unless it is flagged.
                cleaned_additional_data[CLEAR_ENDEMISM_KEY] = True
            self._update_taxon_and_proposal(
                taxonomy, proposal, use_proposal, new_taxon, 'additional_data', cleaned_additional_data)

            if taxonomy.canonical_name != taxon_name:
                if accepted_genus_mismatch:
                    legacy = (taxonomy.legacy_canonical_name or '').replace('\\xa0', '')
                    if taxon_name and taxon_name not in legacy:
                        legacy = f'{legacy};{taxon_name}' if legacy else taxon_name
                    self._update_taxon_and_proposal(
                        taxonomy, proposal, use_proposal, new_taxon,
                        'legacy_canonical_name', legacy[:700]
                    )
                else:
                    self._update_taxon_and_proposal(
                        taxonomy, proposal, use_proposal, new_taxon, 'canonical_name', taxon_name
                    )

            if taxonomic_status:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'taxonomic_status', taxonomic_status.strip().upper())

            # Refresh gbif_data for existing taxa, cached data may be outdated.
            if not new_taxon:
                if taxonomy.col_id:
                    fresh_data = get_species_by_col_id(taxonomy.col_id)
                    if fresh_data:
                        taxonomy.gbif_data = fresh_data
                        taxonomy.save(update_fields=['gbif_data'])
                elif taxonomy.gbif_key:
                    fresh_data = get_species(taxonomy.gbif_key)
                    if fresh_data:
                        taxonomy.gbif_data = fresh_data
                        taxonomy.save(update_fields=['gbif_data'])

            if is_synonym and not accepted_taxon:
                gbif_data = taxonomy.gbif_data or {}
                usage = gbif_data.get('usage')
                is_col_data = isinstance(usage, dict)
                accepted_key = (
                    gbif_data.get('acceptedUsage', {}).get('key', None)
                    if is_col_data else gbif_data.get('acceptedKey', '')
                )

                if accepted_key:
                    if is_col_data:
                        accepted_taxon = Taxonomy.objects.filter(col_id=accepted_key).first()
                    else:
                        accepted_taxon = Taxonomy.objects.filter(gbif_key=accepted_key).first()
                if accepted_key and not accepted_taxon:
                    if is_col_data:
                        accepted_taxon = fetch_all_species_from_gbif(
                            col_id=accepted_key,
                            fetch_children=False,
                            is_synonym=False,
                            fetch_vernacular_names=False,
                            use_name_lookup=False,
                            preserve_taxonomic_status=False
                        )
                    else:
                        accepted_taxon = fetch_all_species_from_gbif(
                            gbif_key=accepted_key,
                            fetch_children=False,
                            is_synonym=False,
                            fetch_vernacular_names=False,
                            use_name_lookup=False,
                            preserve_taxonomic_status=False
                        )

            if accepted_taxon and accepted_taxon.pk == taxonomy.pk:
                accepted_taxon = None

            if accepted_taxon and accepted_taxon.accepted_taxonomy:
                accepted_taxon.accepted_taxonomy = None
                accepted_taxon.save(update_fields=['accepted_taxonomy'])

            if accepted_taxon:
                self._update_taxon_and_proposal(taxonomy, proposal, use_proposal, new_taxon, 'accepted_taxonomy', accepted_taxon)

            # Author(s)
            if authors:
                if new_taxon:
                    taxonomy.author = authors
                    if use_proposal and proposal:
                        proposal.author = authors
                    base_sciname = taxonomy.canonical_name or taxon_name
                    base_sciname = re.sub(r'\s*\([^)]*\)\s*$', '', base_sciname).strip()
                    normalized_sciname = f'{base_sciname} {authors}'.strip()
                    taxonomy.scientific_name = normalized_sciname
                    if use_proposal and proposal:
                        proposal.scientific_name = normalized_sciname
                else:
                    if use_proposal and proposal:
                        proposal.author = authors
                        base_sciname = (taxonomy.scientific_name or taxon_name)
                        base_sciname = re.sub(r'\s*\([^)]*\)\s*$', '', base_sciname).strip()
                        proposal.scientific_name = f'{base_sciname} {authors}'.strip()

            taxonomy.save()
            if proposal:
                proposal.save()

            # Taxon group linking (respects auto-validate in subclass)
            self.add_taxon_to_taxon_group_unvalidated(taxonomy, taxon_group)

            if not is_synonym and harvest_synonyms:
                try:
                    syn_taxa = harvest_synonyms_for_accepted_taxonomy(
                        taxonomy,
                        fetch_vernacular_names=True,
                        accept_language=None,
                    ) or []
                    for syn in syn_taxa:
                        self.add_taxon_to_taxon_group_unvalidated(
                            syn, taxon_group
                        )
                except Exception as syn_exc:
                    logger.exception(
                        f"Error harvesting synonyms for {taxonomy.gbif_key}: {syn_exc}"
                    )

            if is_synonym and taxonomy.accepted_taxonomy and not is_fada_site():
                if use_proposal:
                    create_taxon_proposal(taxonomy.accepted_taxonomy, taxon_group)
                self.add_taxon_to_taxon_group_unvalidated(
                    taxonomy.accepted_taxonomy, taxon_group
                )

            self.finish_processing_row(row, taxonomy)

        except requests.RequestException as e:
            logger.warning('Network error processing row for "%s": %s', taxon_name, e)
            self.handle_error(row, network_error_message(e, f'"{taxon_name}"'))
        except Exception as e:  # noqa
            logger.exception('Error processing row for "%s": %s', taxon_name, e)
            self.handle_error(row, str(e))


class TaxaCSVUpload(DataCSVUpload, TaxaProcessor):
    model_name = 'taxonomy'

    def add_taxon_to_taxon_group_unvalidated(self, taxonomy, taxon_group, proposal=None):
        """
        Respect site preference: auto_validate_taxa_on_upload
        """
        auto_validate = preferences.SiteSetting.auto_validate_taxa_on_upload
        use_proposal = not auto_validate
        self.add_taxon_to_taxon_group(taxonomy, taxon_group, validated=auto_validate, use_proposal=use_proposal)

    def finish_processing_row(self, row, taxonomy):
        # Add to taxon group if missing
        taxon_group = self.upload_session.module_group
        if not taxon_group.taxonomies.filter(id=taxonomy.id).exists():
            taxon_group.taxonomies.add(taxonomy)

        # Import date
        taxonomy.import_date = self.upload_session.uploaded_at.date()
        taxonomy.save()

        self.success_file(row, taxonomy.id)

    def handle_error(self, row, message):
        self.error_file(error_row=row, error_message=message)

    def process_row(self, row):
        taxon_group = self.upload_session.module_group
        harvest_synonyms = self.upload_session.harvest_synonyms
        with transaction.atomic():
            self.process_data(row, taxon_group, harvest_synonyms)
