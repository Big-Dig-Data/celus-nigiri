"""
Module dealing with data in the COUNTER51 format.
"""

import json
import logging
import typing
from abc import ABCMeta, abstractmethod
from copy import deepcopy
from datetime import date, datetime
from http import HTTPStatus

import ijson.backends.yajl2_c as ijson
from ijson import JSONError

from celus_nigiri.record import Author, CounterRecord

from .counter5 import ALLOWED_ITEM_IDS, AntibotBlockError, CounterError, TransportError
from .error_codes import ErrorCode
from .exceptions import SushiException
from .utils import (
    ANTIBOT_DETECTION_SIZE,
    detect_antibot,
    detect_antibot_headers,
    get_date_range,
    parse_date_fuzzy,
)

logger = logging.getLogger(__name__)


def empty_generator() -> typing.Generator[dict, None, None]:
    empty: typing.List[dict] = []
    return (e for e in empty)


class Counter51ReportBase(metaclass=ABCMeta):
    extra_params: typing.Dict[str, str] = {}

    @property
    @abstractmethod
    def dimensions(self) -> typing.List[str]:
        raise NotImplementedError()

    @property
    @abstractmethod
    def allowed_item_ids(self) -> typing.Dict[str, str]:
        raise NotImplementedError()

    def __init__(
        self,
        report: typing.Optional[typing.IO[bytes]] = None,
        http_status_code=None,
        url: typing.Optional[str] = None,
        start_date: typing.Optional[str] = None,
        end_date: typing.Optional[str] = None,
        strict: bool = False,
        http_headers: typing.Optional[typing.Mapping[str, str]] = None,
    ):
        self.url = url
        self.http_headers = http_headers or {}
        self.records = []
        self.queued = False
        self.record_found: bool = False  # is populated once `fd_to_dicts` is called
        self.header = {}
        self.errors: typing.List[typing.Union[CounterError, TransportError]] = []
        self.warnings: typing.List[CounterError] = []
        self.infos: typing.List[CounterError] = []
        self.http_status_code = http_status_code
        self.start_date = start_date and start_date[:7]
        self.end_date = end_date and end_date[:7]
        self.start_date_obj = self.start_date and datetime.strptime(
            self.start_date, "%Y-%m"
        ).date().replace(day=1)
        self.end_date_obj = self.end_date and datetime.strptime(
            self.end_date, "%Y-%m"
        ).date().replace(day=1)
        self.strict = strict

        # Parse it for the first time to extract errors, warnings and infos
        if report:
            self.fd_to_dicts(report)

    def _check_date(self, record_date: date) -> None | date:
        if (self.start_date_obj and (record_date < self.start_date_obj)) or (
            self.end_date_obj and (record_date > self.end_date_obj)
        ):
            if self.strict:
                raise SushiException(
                    "Date in data is not within downloaded range",
                    content=record_date,
                )
            else:
                logger.warning(
                    "Date in data is not within downloaded range (%s)",
                    record_date,
                )
                return None

        return record_date

    def read_report(
        self, header: dict, report_items: typing.Generator[dict, None, None]
    ) -> typing.Generator[CounterRecord, None, None]:
        """
        Reads in the report as returned by the API using Sushi51Client
        """
        for report_item in report_items:
            self.check_item(report_item)
            title = self._item_get_title(report_item)
            title_ids = self._item_get_title_ids(report_item)
            attribute_performances = report_item.get("Attribute_Performance", [])
            for ap in attribute_performances:
                dimension_data = self._extract_dimension_data(self.dimensions, report_item, ap)
                performances = ap.get("Performance", {})
                for metric, data in performances.items():
                    for month, value in data.items():
                        start = datetime.strptime(month, "%Y-%m").date().replace(day=1)
                        if start := self._check_date(start):
                            yield CounterRecord(
                                value=int(value),
                                metric=metric,
                                start=start,
                                title=title,
                                title_ids=title_ids,
                                dimension_data=dimension_data,
                            )

    def check_header(self, header, fd):
        lower_keys = [e.lower() for e in header]
        for field in ["release", "report_id", "report_name"]:  # mandatory header fields
            if field not in lower_keys:
                raise SushiException("Incorrect format", content=fd.read())

    def check_item(self, item: dict):
        """Check whether the item is valid"""
        self.check_item_root(item)
        if isinstance(item["Attribute_Performance"], list):
            for ap in item["Attribute_Performance"]:
                self.check_performance_extra_ids(ap)

    def check_item_root(self, item: dict):
        if "Attribute_Performance".lower() not in (e.lower() for e in item.keys()):
            raise SushiException(
                "Missing 'Attribute_Performance' field",
                content=json.dumps(item),
            )

    def check_performance_extra_ids(self, item: dict):
        """Check that there are no extra title IDs"""
        allowed = {e.lower() for e in self.allowed_item_ids}
        ids_keys = {e.lower() for e in (item.get("Item_ID", {}) or {}).keys()}
        extra = ids_keys - allowed
        if extra:
            raise SushiException(f"Extra IDs not allowed {extra}", content=json.dumps(item))

    def extract_errors(self, data):
        from .client import Sushi51Client

        sushi_errors = Sushi51Client.extract_errors_from_data(data)

        if any(str(e.code) == str(ErrorCode.PREPARING_DATA.value) for e in sushi_errors):
            # special status telling us we should retry later
            self.queued = True

        for sushi_error in sushi_errors:
            counter_error = CounterError.from_sushi_error(sushi_error)
            if sushi_error.is_warning:
                self.warnings.append(counter_error)
            elif sushi_error.is_info:
                self.infos.append(counter_error)
            else:
                self.errors.append(counter_error)

    def handle_404(
        self, fd: typing.IO[bytes]
    ) -> typing.Tuple[dict, typing.Generator[dict, None, None]]:
        """
        COUNTER 5.1 dropped Exception 3000 (Report Not Supported). The report type is part
        of the URL path, so the server signals an unsupported report by responding with
        HTTP 404 (see Appendix D of the CoP 5.1). The body usually contains no SUSHI data.
        """
        try:
            header, items = self.fd_to_dicts(fd, handle_not_found=False)
        except (SushiException, ValueError, JSONError):
            # the body is not a valid SUSHI report
            header, items = {}, empty_generator()
        fd.seek(0)

        if any(isinstance(e, (CounterError, AntibotBlockError)) for e in self.errors):
            # the body contained a proper SUSHI exception or an anti-bot block
            return header, items

        # Drop generic transport errors and replace them with "Report Not Supported"
        self.errors = [e for e in self.errors if not isinstance(e, TransportError)]
        self.errors.append(
            CounterError(
                code=ErrorCode.REPORT_NOT_SUPPORTED.value,
                message=f"Report not supported (HTTP {self.http_status_code} returned)",
                data=self.url,
            )
        )
        return header, items

    def fd_to_dicts(
        self, fd: typing.IO[bytes], handle_not_found: bool = True
    ) -> typing.Tuple[dict, typing.Generator[dict, None, None]]:
        if handle_not_found and self.http_status_code == HTTPStatus.NOT_FOUND:
            return self.handle_404(fd)

        def dict_contains_valid_dates(raw_gen: typing.Generator[dict, None, None]) -> bool:
            present = False
            for item in raw_gen:
                for aperformance in item.get("Attribute_Performance", []):
                    if performance := aperformance.get("Performance"):
                        for values in performance.values():
                            for item_date in values.keys():
                                if item_date_obj := parse_date_fuzzy(item_date):
                                    if self._check_date(item_date_obj.replace(day=1)):
                                        if not self.strict:
                                            return True
                                        present = True
                                else:
                                    raise SushiException(
                                        "Incorrect date string",
                                        content=item_date,
                                    )
                # For IR
                for iitem in item.get("Items", []):
                    for aperformance in iitem.get("Attribute_Performance", []):
                        if performance := aperformance.get("Performance"):
                            for values in performance.values():
                                for item_date in values.keys():
                                    if item_date_obj := parse_date_fuzzy(item_date):
                                        if self._check_date(item_date_obj.replace(day=1)):
                                            if not self.strict:
                                                return True
                                            present = True
                                    else:
                                        raise SushiException(
                                            "Incorrect date string",
                                            content=item_date,
                                        )

            return present

        # make sure that fd is at the beginning
        fd.seek(0)

        # first check whether it is not an error report
        # skip potential leading whitespace
        first_character = fd.read(1)  # type: bytes
        while first_character.isspace():
            first_character = fd.read(1)
        fd.seek(0)

        if first_character == b"[":
            # entire json can be a list of errors
            self.extract_errors(json.load(fd))
            return {}, empty_generator()

        elif first_character == b'"':
            # stringified header with an error received
            json_string = json.load(fd)
            data = json.loads(json_string)
            self.extract_errors(data)
            header = data.get("Report_Header", {})
            self.header = deepcopy(header)
            return data, empty_generator()

        elif first_character != b"{":
            if provider := detect_antibot_headers(self.http_headers) or detect_antibot(
                fd.read(ANTIBOT_DETECTION_SIZE)
            ):
                self.errors.append(
                    AntibotBlockError(provider=provider, http_status=self.http_status_code)
                )
            else:
                self.errors.append(
                    TransportError(
                        http_status=self.http_status_code, message="Non SUSHI data returned"
                    )
                )
            fd.seek(0)
            return {}, empty_generator()

        # Try to read the data
        self.record_found = dict_contains_valid_dates(ijson.items(fd, "Report_Items.item"))
        fd.seek(0)
        if self.record_found:
            items = ijson.items(fd, "Report_Items.item")
        else:
            self.record_found = dict_contains_valid_dates(ijson.items(fd, "body.Report_Items.item"))
            fd.seek(0)
            if self.record_found:
                items = ijson.items(fd, "body.Report_Items.item")
            else:
                items = empty_generator()
        fd.seek(0)

        # try to read the header
        header = next(ijson.items(fd, "Report_Header"), None)
        fd.seek(0)
        # check whether the header is not located in 'body' element
        if not header:
            header = dict(ijson.kvitems(fd, "body.Report_Header"))
            fd.seek(0)

        if not self.record_found and not header:
            # not data and header not found entire json could be a header
            header = json.load(fd)
        fd.seek(0)

        # Extract errors
        if header:
            # Try to extract exceptions from header
            self.extract_errors(header)
            if not any((self.errors, self.warnings, self.infos)):
                # no  error/warning/info = > file has to contain a valid header
                self.check_header(header, fd)
                fd.seek(0)
            self.header = deepcopy(header)
        elif not self.record_found:
            # Header is missing and no data
            raise SushiException("Incorrect format", content=fd.read())
        else:
            # Header is empty, but data are present
            pass

        # error can be placed outside of header
        # look for them only if the header is missing or there are no data records
        # - if we look for them in each case, it can add quite some overhead for large files
        #   (like 20s for a 50 MB file)
        if (
            (not header or not self.record_found)
            and not self.errors
            and not self.warnings
            and not self.infos
        ):
            # Extract exceptions from root
            self.extract_errors(list(ijson.items(fd, "Exceptions.item")))  # In <root>
            fd.seek(0)
            self.extract_errors(dict(ijson.kvitems(fd, "Exception")))  # Single exception in <root>
            fd.seek(0)
            # Extract exception(s) from body
            self.extract_errors(list(ijson.items(fd, "body.Exceptions.item")))
            fd.seek(0)
            self.extract_errors(dict(ijson.kvitems(fd, "body.Exception")))
            fd.seek(0)

        return header, items

    @classmethod
    def get_filter_dates(cls, header: dict) -> tuple[None | str, None | str]:
        report_filters = header.get("Report_Filters", {})
        if not isinstance(report_filters, dict):
            return None, None
        return report_filters.get("Begin_Date"), report_filters.get("End_Date")

    def get_months(self, fd: typing.IO[bytes]) -> typing.List[date]:
        pos = fd.tell()

        header, _ = self.fd_to_dicts(fd)

        # Try to obtain End_Date and Begin_Date from report filter
        date_start_str, date_end_str = self.get_filter_dates(header)

        fd.seek(pos)

        date_start = parse_date_fuzzy(date_start_str or "")
        date_end = parse_date_fuzzy(date_end_str or "")
        if date_start and date_end:
            return get_date_range(date_start, date_end)
        else:
            return []

    def file_to_records(self, filename: str) -> typing.Generator[CounterRecord, None, None]:
        f = open(filename, "rb")  # file will be closed later (once generator struct is discarded)
        header, items = self.fd_to_dicts(f)
        return self.read_report(header, items)

    @classmethod
    def file_to_input(cls, filename: str):
        with open(filename, "r", encoding="utf-8") as infile:
            return json.load(infile)

    @classmethod
    def _item_get_title(cls, item):
        return item.get("Title")

    @classmethod
    def _item_get_title_ids(cls, item) -> typing.Dict[str, str]:
        return cls._extract_title_ids(item.get("Item_ID", {}) or {})

    @classmethod
    def _item_get_item_ids(cls, item) -> typing.Dict[str, str]:
        return {}

    @classmethod
    def _item_get_publication_date(cls, item) -> typing.Optional[str]:
        return None

    @classmethod
    def _item_get_authors(cls, item) -> typing.Optional[typing.List[Author]]:
        return None

    @classmethod
    def _item_get_item(self, item) -> typing.Optional[str]:
        return None

    @classmethod
    def _extract_title_ids(cls, values: dict) -> dict:
        ret = {}
        for name, value in values.items():
            if id_type := cls.allowed_item_ids.get(name):
                ret[id_type] = value
        return ret

    @classmethod
    def _extract_dimension_data(cls, dimensions: list, *parts: dict):
        ret = {}
        for dim in dimensions:
            for part in parts:
                if dim in part:
                    ret[dim] = part[dim]
                    break
        return ret


class Counter51DRReport(Counter51ReportBase):
    extra_params: typing.Dict[str, str] = {"attributes_to_show": "Access_Method"}
    dimensions = ["Access_Method", "Data_Type", "Publisher", "Platform"]
    allowed_item_ids = ALLOWED_ITEM_IDS["DR"]

    @classmethod
    def _item_get_title(cls, item):
        return item.get("Database")


class Counter51TRReport(Counter51ReportBase):
    extra_params: typing.Dict[str, str] = {
        "attributes_to_show": "YOP|Access_Method|Access_Type",
    }
    dimensions = [
        "Access_Type",
        "Access_Method",
        "Data_Type",
        "YOP",
        "Publisher",
        "Platform",
    ]
    allowed_item_ids = ALLOWED_ITEM_IDS["TR"]


class Counter51PRReport(Counter51ReportBase):
    extra_params: typing.Dict[str, str] = {"attributes_to_show": "Access_Method"}
    dimensions = ["Access_Method", "Data_Type", "Platform"]
    allowed_item_ids = ALLOWED_ITEM_IDS["PR"]


class Counter51IRReport(Counter51ReportBase):
    extra_params: typing.Dict[str, str] = {
        "attributes_to_show": "Authors|Publication_Date|YOP|Access_Method"
        "|Access_Type|Article_Version",
        "include_parent_details": True,
    }
    dimensions = [
        "Access_Type",
        "Access_Method",
        "Data_Type",
        "YOP",
        "Publisher",
        "Platform",
        "Article_Version",
        "Parent_Data_Type",
    ]
    allowed_item_ids = ALLOWED_ITEM_IDS["IR"]

    def read_report(
        self, header: dict, report_items: typing.Generator[dict, None, None]
    ) -> typing.Generator[CounterRecord, None, None]:
        """
        Reads in the report as returned by the API using Sushi51Client
        """
        for report_item in report_items:
            title = self._item_get_title(report_item)
            title_ids = self._item_get_title_ids(report_item)
            # Data_Type can be present here for Title and
            # in nested data for Item we need to preserve the one for the title
            parent_data_type = report_item.get("Data_Type")
            for item in report_item.get("Items", []):
                self.check_item(item)
                item_name = self._item_get_item(item)
                item_ids = self._item_get_item_ids(item)
                item_publication_date = self._item_get_publication_date(item)
                item_authors = self._item_get_authors(item)
                attribute_performances = item.get("Attribute_Performance", [])
                for ap in attribute_performances:
                    dimension_data = self._extract_dimension_data(
                        self.dimensions, ap, item, report_item
                    )
                    if parent_data_type:
                        dimension_data["Parent_Data_Type"] = parent_data_type
                    performances = ap.get("Performance", {})
                    for metric, data in performances.items():
                        for month, value in data.items():
                            start = datetime.strptime(month, "%Y-%m").date().replace(day=1)
                            if start := self._check_date(start):
                                yield CounterRecord(
                                    value=int(value),
                                    metric=metric,
                                    start=start,
                                    title=title,
                                    title_ids=title_ids,
                                    item=item_name,
                                    item_ids=item_ids,
                                    item_publication_date=item_publication_date,
                                    item_authors=item_authors,
                                    dimension_data=dimension_data,
                                )

    def _item_get_item(self, data: dict):
        return data.get("Item", data)

    @classmethod
    def _item_get_item_ids(cls, item):
        return cls._extract_title_ids(item.get("Item_ID", {}) or {})

    @classmethod
    def _item_get_publication_date(cls, item) -> typing.Optional[str]:
        return item.get("Publication_Date")

    @classmethod
    def _item_get_authors(cls, item) -> typing.Optional[typing.List[Author]]:
        res = []
        for author in item.get("Authors", []):
            res.append(
                Author(name=author.get("Name"), ISNI=author.get("ISNI"), ORCID=author.get("ORCID"))
            )
        return res or None


class Counter51IRM1Report(Counter51IRReport):
    extra_params: typing.Dict[str, str] = {}  # no extra params, removes the inherited ones
    # IR_M1 for C51 has Data_Type dimension, which is not present in C5
    dimensions = ["Publisher", "Platform", "Data_Type"]
    allowed_item_ids = ALLOWED_ITEM_IDS["IR_M1"]

    def read_report(
        self, header: dict, report_items: typing.Generator[dict, None, None]
    ) -> typing.Generator[CounterRecord, None, None]:
        """
        Reads in the report as returned by the API using Sushi51Client
        Overrides parent to prevent adding Parent_Data_Type (IR_M1 doesn't use parent data)
        """
        for report_item in report_items:
            title = self._item_get_title(report_item)
            title_ids = self._item_get_title_ids(report_item)
            for item in report_item.get("Items", []):
                self.check_item(item)
                item_name = self._item_get_item(item)
                item_ids = self._item_get_item_ids(item)
                item_publication_date = self._item_get_publication_date(item)
                item_authors = self._item_get_authors(item)
                attribute_performances = item.get("Attribute_Performance", [])
                for ap in attribute_performances:
                    dimension_data = self._extract_dimension_data(
                        self.dimensions, ap, item, report_item
                    )
                    # Note: Parent_Data_Type is NOT added here (unlike Counter51IRReport)
                    performances = ap.get("Performance", {})
                    for metric, data in performances.items():
                        for month, value in data.items():
                            start = datetime.strptime(month, "%Y-%m").date().replace(day=1)
                            if start := self._check_date(start):
                                yield CounterRecord(
                                    value=int(value),
                                    metric=metric,
                                    start=start,
                                    title=title,
                                    title_ids=title_ids,
                                    item=item_name,
                                    item_ids=item_ids,
                                    item_publication_date=item_publication_date,
                                    item_authors=item_authors,
                                    dimension_data=dimension_data,
                                )
