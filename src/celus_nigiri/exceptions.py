import typing


class SushiException(Exception):
    def __init__(self, text, *, http_status_code: typing.Optional[int] = None, content=None):
        """
        :param text: description of the problem
        :param http_status_code: HTTP status code of the response which caused the exception
            (None when the data did not come from an HTTP response, e.g. parsed from a file)
        :param content: additional data related to the exception
        """
        self.text = text
        self.http_status_code = http_status_code
        self.content = content

    def __str__(self):
        return "Sushi exception: {}".format(self.text)
