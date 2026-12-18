import csv
import re
import copy
import logging
from io import StringIO

from bims.scripts.species_keys import *  # noqa
from bims.models import (
    UploadSession
)
from bims.utils.domain import get_current_domain

logger = logging.getLogger('bims')

FALLBACK_ENCODINGS = ("utf-8-sig", "utf-8", "cp1252", "latin-1")


class DataCSVUpload(object):
    upload_session = UploadSession.objects.none()
    error_list = []
    success_list = []
    headers = []
    total_rows = 0
    domain = ''
    csv_dict_reader = None
    model_name = ''

    def process_started(self):
        pass

    def process_ended(self):
        pass

    def start(self, encoding='utf-8-sig'):
        """
        Start processing the CSV file from the upload session.
        """
        self.error_list = []
        self.success_list = []
        self.domain = get_current_domain()

        try:
            with open(self.upload_session.process_file.path, 'rb') as fh:
                raw = fh.read()
        except Exception as e:
            self.upload_session.error_notes = f"Error reading file: {e}"
            self.upload_session.canceled = True
            self.upload_session.save()
            self.process_ended()
            return

        tried = [encoding] + [e for e in FALLBACK_ENCODINGS if e != encoding]
        text = None
        last_exc = None
        for enc in tried:
            try:
                text = raw.decode(enc)
                break
            except UnicodeDecodeError as exc:
                last_exc = exc
                continue

        if text is None:
            self.upload_session.error_notes = (
                f"Could not decode file with encodings {tried}: {last_exc}"
            )
            self.upload_session.canceled = True
            self.upload_session.save()
            self.process_ended()
            return

        try:
            self.total_rows = max(0, len(text.splitlines()) - 1)
        except Exception as e:
            self.upload_session.error_notes = f"Error counting rows: {e}"
            self.upload_session.canceled = True
            self.upload_session.save()
            self.process_ended()
            return

        self.process_started()

        try:
            self.csv_dict_reader = csv.DictReader(StringIO(text))
            self.process_csv_dict_reader()
        except Exception as e:
            self.upload_session.error_notes = f"Unexpected error: {e}"
            self.upload_session.canceled = True
            self.upload_session.save()
        finally:
            self.process_ended()

    def error_file(self, error_row, error_message):
        """
        Write to error file
        :param error_row: error data
        :param error_message: error message for this row
        """
        logger.log(
            level=logging.ERROR,
            msg=str(error_message)
        )
        error_row['error_message'] = error_message
        self.error_list.append(error_row)

    def success_file(self, success_row, data_id):
        """
        Write to success file
        :param success_row: success data
        :param data_id: id of the added data
        """
        success_row['link'] = 'http://{d}/admin/bims/{model}/{id}'.format(
            model=self.model_name,
            d=self.domain,
            id=data_id
        )
        self.success_list.append(success_row)

    def finish(self, headers):
        """
        Finishing the csv upload process
        """
        file_name = (
            self.upload_session.process_file.name.replace(
                'taxa-file/', '')
        )
        file_path = (
            self.upload_session.process_file.path.replace(file_name, '')
        )

        # Create error file
        # TODO : Done it simultaneously with file processing
        if self.error_list:
            error_headers = copy.deepcopy(headers)
            if 'error_message' not in error_headers:
                error_headers.append('error_message')
            if 'link' in error_headers:
                error_headers.remove('link')
            error_file_path = '{path}error_{name}'.format(
                path=file_path,
                name=file_name
            )
            with open(error_file_path, mode='w') as csv_file:
                writer = csv.writer(
                    csv_file, delimiter=',', quotechar='"',
                    quoting=csv.QUOTE_MINIMAL)
                writer.writerow(error_headers)
                for data in self.error_list:
                    data_list = []
                    for key in error_headers:
                        try:
                            data_list.append(data[key])
                        except KeyError:
                            continue
                    writer.writerow(data_list)
            self.upload_session.error_file.name = (
                'taxa-file/error_{}'.format(
                    file_name
                )
            )

        # Create success file
        # TODO : Done it simultaneously with file processing
        if self.success_list:
            success_headers = copy.deepcopy(headers)
            if 'link' not in success_headers:
                success_headers.append('link')
            if 'error_message' in success_headers:
                success_headers.remove('error_message')
            success_file_path = '{path}success_{name}'.format(
                path=file_path,
                name=file_name
            )
            with open(success_file_path, mode='w') as csv_file:
                writer = csv.writer(
                    csv_file, delimiter=',', quotechar='"',
                    quoting=csv.QUOTE_MINIMAL)
                writer.writerow(success_headers)
                for data in self.success_list:
                    data_list = []
                    for key in success_headers:
                        try:
                            data_list.append(data[key])
                        except KeyError:
                            continue
                    writer.writerow(data_list)
            self.upload_session.success_file.name = (
                'taxa-file/success_{}'.format(
                    file_name
                )
            )

        self.upload_session.processed = True
        self.upload_session.progress = 'Finished'
        self.upload_session.save()

    @staticmethod
    def row_value(row, key, all_keys=None):
        """
        Retrieve the value of a specified key from a CSV row, with optional key mapping.

        :param row: Dictionary representing a row of CSV data.
        :param key: The key whose value needs to be retrieved.
        :param all_keys: Optional dictionary for case-insensitive key mapping,
                         where keys are in UPPERCASE and map to original key names.
                         Example: {'CONSERVATION VALUE': 'Conservation value'}
        :return: The cleaned value associated with the key, or an empty string if the key is not found.
        """
        if all_keys is None:
            all_keys = {}

        row_value = ''
        try:
            # Use mapped key from all_keys if the provided key is not directly in the row
            if key not in row:
                if key.upper() in all_keys:
                    key = all_keys[key.upper()]

            # Retrieve the value and clean it
            row_value = row.get(key, '')
            row_value = row_value.replace('\xa0', ' ')
            row_value = row_value.replace('\xc2', '')
            row_value = row_value.replace('\xca', ' ')
            row_value = row_value.replace('\\xa0', '')
            row_value = row_value.replace('Ò', '“').replace('Ó', '”')
            row_value = row_value.strip()
            row_value = re.sub(r' +', ' ', row_value)
        except (KeyError, AttributeError):
            pass
        return row_value

    def process_csv_dict_reader(self):
        """
        Read and process data from csv file, supporting resume from a
        previously saved checkpoint (upload_session.start_row).
        """
        from django.utils import timezone
        start_row = self.upload_session.start_row or 0
        index = 1
        for row in self.csv_dict_reader:
            if UploadSession.objects.get(id=self.upload_session.id).canceled:
                print('Canceled')
                return

            # Skip already-processed rows when resuming from a checkpoint
            if index <= start_row:
                index += 1
                continue

            logger.debug(row)
            self.upload_session.progress = '{index}/{total}'.format(
                index=index,
                total=self.total_rows
            )
            # Record checkpoint: all rows before this one are complete
            self.upload_session.start_row = index - 1
            self.upload_session.last_progress_update = timezone.now()
            self.upload_session.save()
            index += 1

            try:
                self.process_row(row=row)
            except Exception as e:
                logger.exception('Error processing row %s: %s', index - 1, e)
                self.error_file(row, str(e))

        self.finish(self.csv_dict_reader.fieldnames)

    def process_row(self, row):
        """ Processing row of the csv files """
        raise NotImplementedError(
            'DataCSVUpload subclass must implement process_row')
