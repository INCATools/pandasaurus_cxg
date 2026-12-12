import io
import logging

import pytest

from pandasaurus_cxg.utils.logging_config import NoErrorFilter, configure_logger


@pytest.fixture
def logger():
    return configure_logger()


def own_handlers(logger):
    """The handlers configure_logger adds (newer pytest attaches its own capture handlers too)."""
    return [h for h in logger.handlers if type(h) is logging.StreamHandler]


def test_configure_logger(logger):
    # Check if the logger has the expected name
    assert logger.name == "pandasaurus_cxg.utils.logging_config"

    # Check if the logger level is set to INFO
    assert logger.level == logging.INFO

    # Check if there are exactly two handlers (one for INFO and one for ERROR)
    assert len(own_handlers(logger)) == 2

    # Check if the logger's INFO handler has the expected level and filter
    info_handler = own_handlers(logger)[0]
    assert info_handler.level == logging.INFO
    assert len(info_handler.filters) == 0  # No filters for INFO

    # Check if the logger's ERROR handler has the expected level and filter
    error_handler = own_handlers(logger)[1]
    assert error_handler.level == logging.ERROR
    assert len(error_handler.filters) == 1  # One filter for excluding ERROR logs
    assert isinstance(error_handler.filters[0], NoErrorFilter)


def test_configure_logger_is_idempotent(logger):
    handlers = own_handlers(logger)
    again = configure_logger()
    assert again is logger
    assert own_handlers(again) == handlers


def test_configure_logger_does_not_duplicate_messages(logger):
    configure_logger()
    configure_logger()
    buffer = io.StringIO()
    handlers = own_handlers(logger)
    old_streams = [h.setStream(buffer) for h in handlers]
    try:
        logger.info("hello once")
    finally:
        for handler, stream in zip(handlers, old_streams):
            handler.setStream(stream)
    assert buffer.getvalue().count("hello once") == 1
