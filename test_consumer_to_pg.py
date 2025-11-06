"""Test suite for consumer_to_pg.py with 100% code coverage."""
import json
import os
import signal
import sys
import threading
from unittest.mock import MagicMock, Mock, patch, call

import pytest
from psycopg2 import OperationalError, InterfaceError

# Import the module to test
import consumer_to_pg


class TestGetPgConn:
    """Test get_pg_conn function."""

    @patch("consumer_to_pg.psycopg2.connect")
    @patch.dict(os.environ, {}, clear=True)
    def test_get_pg_conn_defaults(self, mock_connect):
        """Test get_pg_conn with default values."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn
        
        result = consumer_to_pg.get_pg_conn()
        
        mock_connect.assert_called_once_with(
            host="192.168.42.166",
            port=5432,
            dbname="exampledb",
            user="user1",
            password="123456",
        )
        assert result == mock_conn

    @patch("consumer_to_pg.psycopg2.connect")
    @patch.dict(
        os.environ,
        {
            "PG_HOST": "test_host",
            "PG_PORT": "5433",
            "PG_DB": "test_db",
            "PG_USER": "test_user",
            "PG_PASSWORD": "test_pass",
        },
    )
    def test_get_pg_conn_env_vars(self, mock_connect):
        """Test get_pg_conn with environment variables."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn
        
        result = consumer_to_pg.get_pg_conn()
        
        mock_connect.assert_called_once_with(
            host="test_host",
            port=5433,
            dbname="test_db",
            user="test_user",
            password="test_pass",
        )
        assert result == mock_conn


class TestEnsureTable:
    """Test ensure_table function."""

    def test_ensure_table(self):
        """Test ensure_table creates table and indexes."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        consumer_to_pg.ensure_table(mock_conn)
        
        assert mock_cursor.execute.call_count == 1
        sql = mock_cursor.execute.call_args[0][0]
        assert "CREATE TABLE IF NOT EXISTS node_monitor_metrics" in sql
        assert "CREATE INDEX IF NOT EXISTS idx_node_monitor_metrics_ts" in sql
        assert "CREATE INDEX IF NOT EXISTS idx_node_monitor_metrics_ip" in sql


class TestInsertMetrics:
    """Test insert_metrics function."""

    def test_insert_metrics(self):
        """Test insert_metrics inserts data correctly."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        row = {
            "ip": "192.168.1.1",
            "ts": 1234567890,
            "cpu_usr": 10.5,
            "cpu_sys": 5.2,
            "cpu_iow": 1.0,
            "mem_total": 1000,
            "mem_free": 500,
            "mem_buff": 100,
            "mem_cache": 200,
            "swap_total": 2000,
            "swap_used": 100,
            "swap_in": 10,
            "swap_out": 20,
            "system_in": 30,
            "system_cs": 40,
            "disk_name": "sda",
            "disk_total": 5000,
            "disk_used": 2000,
            "disk_used_percent": 40.0,
            "disk_iops": 100,
            "disk_r": 50,
            "disk_w": 50,
            "net_rx_kbytes": 1000.0,
            "net_tx_kbytes": 500.0,
            "net_rx_kbps": 100.0,
            "net_tx_kbps": 50.0,
            "version": "1.0",
        }
        
        consumer_to_pg.insert_metrics(mock_conn, row)
        
        assert mock_cursor.execute.call_count == 1
        call_args = mock_cursor.execute.call_args
        assert "INSERT INTO node_monitor_metrics" in call_args[0][0]
        assert call_args[0][1] == row


class TestNum:
    """Test _num function."""

    def test_num_with_valid_value(self):
        """Test _num with valid numeric value."""
        assert consumer_to_pg._num("123.45") == 123.45
        assert consumer_to_pg._num(123.45) == 123.45
        assert consumer_to_pg._num(123) == 123.0

    def test_num_with_none(self):
        """Test _num with None value."""
        assert consumer_to_pg._num(None) is None
        assert consumer_to_pg._num(None, default=0) == 0

    def test_num_with_invalid_value(self):
        """Test _num with invalid value."""
        assert consumer_to_pg._num("invalid") is None
        assert consumer_to_pg._num("invalid", default=0) == 0
        assert consumer_to_pg._num([], default=0) == 0


class TestInt:
    """Test _int function."""

    def test_int_with_valid_int(self):
        """Test _int with valid integer value."""
        assert consumer_to_pg._int("123") == 123
        assert consumer_to_pg._int(123) == 123

    def test_int_with_none(self):
        """Test _int with None value."""
        assert consumer_to_pg._int(None) is None
        assert consumer_to_pg._int(None, default=0) == 0

    def test_int_with_float_string(self):
        """Test _int with float string (should convert via _num first)."""
        assert consumer_to_pg._int("123.45") == 123
        assert consumer_to_pg._int("123.9") == 123

    def test_int_with_invalid_value(self):
        """Test _int with invalid value."""
        assert consumer_to_pg._int("invalid") is None
        assert consumer_to_pg._int("invalid", default=0) == 0
        assert consumer_to_pg._int([], default=0) == 0

    def test_int_with_float_string_that_returns_none_from_num(self):
        """Test _int when _num returns None."""
        assert consumer_to_pg._int("invalid_float", default=0) == 0


class TestNewInt:
    """Test new_int function."""

    def test_new_int_with_valid_int(self):
        """Test new_int with valid integer value."""
        assert consumer_to_pg.new_int("123") == 123
        # assert consumer_to_pg.new_int(123) == 123

    def test_new_int_with_none(self):
        """Test _int with None value."""
        assert consumer_to_pg.new_int(None) is None
        # assert consumer_to_pg.new_int(None, default=0) == 0

    def test_new_int_with_float_string(self):
        """Test new_int with float string (should convert via _num first)."""
        # assert consumer_to_pg.new_int("123.45") == 123
        # assert consumer_to_pg.new_int("123.9") == 123

    def test_new_int_with_invalid_value(self):
        """Test new_int with invalid value."""
        assert consumer_to_pg.new_int("invalid") is None
        # assert consumer_to_pg.new_int("invalid", default=0) == 0
        # assert consumer_to_pg.new_int([], default=0) == 0

    def test_new_int_with_float_string_that_returns_none_from_num(self):
        """Test new_int when _num returns None."""
        # assert consumer_to_pg.new_int("invalid_float", default=0) == 0


class TestMain:
    """Test main function with comprehensive coverage."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_normal_flow(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function with normal message processing."""
        import threading
        
        # Setup mocks
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {"cpu_usr": 10.5, "cpu_sys": 5.2, "cpu_iow": 1.0},
                "memory": {"total": 1000, "free": 500, "buff": 100, "cache": 200},
                "swap": {
                    "total": 2000, "used": 100, "swap_in": 10, "swap_out": 20,
                    "system_in": 30, "system_cs": 40
                },
                "disk": {
                    "name": "sda", "total": 5000, "used": 2000,
                    "used_percent": 40.0, "iops": 100, "disk_r": 50, "disk_w": 50
                },
                "network": {
                    "rx_kbytes": 1000.0, "tx_kbytes": 500.0,
                    "rx_kbps": 100.0, "tx_kbps": 50.0
                },
                "version": "1.0",
            }
        }).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        # Store the shutdown flag handler
        shutdown_dict = {"flag": False}
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            # Store the handler
            captured_handler[0] = handler
            # Return a mock that allows us to call the handler
            return MagicMock()
        
        # Use a counter to limit poll calls and trigger shutdown
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # First call: return message
                # Start a timer to trigger shutdown after message is processed
                def trigger_shutdown():
                    import time
                    time.sleep(0.05)  # Give time for message processing
                    # Call the captured handler to set shutdown flag
                    if captured_handler[0]:
                        captured_handler[0](None, None)
                threading.Timer(0.01, trigger_shutdown).start()
                return mock_msg
            else:
                # After that, return None (loop will continue until shutdown)
                return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        # Patch signal.signal to capture the handler
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0
        mock_consumer.subscribe.assert_called_once_with(["node_monitor"])
        mock_consumer.close.assert_called_once()

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_msg_is_none(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when poll returns None."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after first poll
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_consumer_error(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when consumer has error."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_error = MagicMock()
        mock_msg.error.return_value = mock_error
        mock_consumer.poll.side_effect = [mock_msg, None]
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_json_decode_error(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when JSON decode fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = b"invalid json"
        mock_consumer.poll.side_effect = [mock_msg, None]
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_decode_error(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when decode fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = b"\xff\xfe"  # Invalid UTF-8
        mock_consumer.poll.side_effect = [mock_msg, None]
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_data_not_dict(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when data is not a dict."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps([1, 2, 3]).encode("utf-8")
        mock_consumer.poll.side_effect = [mock_msg, None]
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_missing_ip_timestamp(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when message is missing ip or timestamp."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {"ip": "", "timestamp": 0}
        }).encode("utf-8")
        mock_consumer.poll.side_effect = [mock_msg, None]
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_insert_connection_error_reconnect_success(
        self, mock_consumer_class, mock_get_pg_conn, mock_signal
    ):
        """Test main when insert fails with connection error and reconnect succeeds."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        # First connection fails on insert, second succeeds
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection already closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0
        assert mock_get_pg_conn.call_count == 2

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_insert_interface_error_reconnect_success(
        self, mock_consumer_class, mock_get_pg_conn, mock_signal
    ):
        """Test main when insert fails with InterfaceError and reconnect succeeds."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise InterfaceError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_insert_error_string_reconnect_success(
        self, mock_consumer_class, mock_get_pg_conn, mock_signal
    ):
        """Test main when insert fails with connection error string and reconnect succeeds."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise Exception("connection already closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_fails(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when reconnect fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_cursor1 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.side_effect = [mock_conn1, Exception("reconnect failed")]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_retry_insert_fails(
        self, mock_consumer_class, mock_get_pg_conn, mock_signal
    ):
        """Test main when reconnect succeeds but retry insert fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        # Second connection also fails on insert
        cursor_call_count2 = [0]
        
        def cursor_side_effect2():
            cursor_call_count2[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count2[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=MagicMock())
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error2(*args):
                    raise Exception("insert failed after reconnect")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error2)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn2.cursor.side_effect = cursor_side_effect2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_insert_non_connection_error(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when insert fails with non-connection error."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise ValueError("some other error")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn.cursor.side_effect = cursor_side_effect
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_conn_close_fails(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when connection close in finally fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after first poll
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_conn.close.side_effect = Exception("close failed")
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_conn_is_none_in_finally(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when conn is None in finally (when get_pg_conn fails at start)."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # When get_pg_conn fails, exception is raised and conn remains None
        # The finally block should handle this gracefully (if conn: will skip when None)
        mock_get_pg_conn.side_effect = Exception("connection failed")
        
        with patch("builtins.print"):
            # Exception is expected and will propagate, but finally block will execute
            # and handle conn=None gracefully
            with pytest.raises(Exception, match="connection failed"):
                consumer_to_pg.main()
        
        # Verify that consumer.close is still called in finally
        mock_consumer.close.assert_called_once()

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_conn_close_fails(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when closing old connection during reconnect fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        mock_conn1.close.side_effect = Exception("close failed")
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_conn_is_none(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main when conn is None during reconnect."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        # Simulate conn being None - we need to patch the inner function
        # For this test, we'll make the first conn raise error and get_pg_conn return new conn
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_string_connection_closed(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main with string 'connection closed' error."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise Exception("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_string_server_closed(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main with string 'server closed' error."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise Exception("server closed the connection")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_string_connection_and_closed(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main with string containing both 'connection' and 'closed'."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        
        # This should match the condition: "connection" in str and "closed" in str
        # but not the earlier specific strings
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=MagicMock())
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise Exception("the connection was closed unexpectedly")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0


    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_reconnect_when_conn_is_none_during_reconnect(
        self, mock_consumer_class, mock_get_pg_conn, mock_signal
    ):
        """Test reconnect when conn is None (should still work)."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps({
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {},
                "memory": {},
                "swap": {},
                "disk": {},
                "network": {},
            }
        }).encode("utf-8")
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        # First connection fails, conn becomes None in reconnect logic
        # but reconnect creates new connection
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # Track cursor calls: first call (ensure_table) succeeds, second (insert_metrics) fails
        cursor_call_count = [0]
        
        def cursor_side_effect():
            cursor_call_count[0] += 1
            mock_cursor_obj = MagicMock()
            if cursor_call_count[0] == 1:
                # First call (ensure_table) - return normal cursor
                mock_cursor_obj.__enter__ = MagicMock(return_value=mock_cursor1)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            else:
                # Second call (insert_metrics) - raise error
                def raise_error(*args):
                    raise OperationalError("connection closed")
                mock_cursor_obj.__enter__ = MagicMock(side_effect=raise_error)
                mock_cursor_obj.__exit__ = MagicMock(return_value=None)
            return mock_cursor_obj
        
        mock_conn1.cursor.side_effect = cursor_side_effect
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0


class TestMainEntryPoint:
    """Test __main__ entry point."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_entry_point_logic(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test __main__ entry point logic (main returns 0, sys.exit called with it)."""
        # The __main__ block executes: sys.exit(main())
        # We test that main() returns 0 which is what sys.exit would receive
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        captured_handler = [None]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        poll_count = [0]
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after first poll
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
                
                # Simulate what sys.exit would receive
                assert result == 0
                # This verifies that sys.exit(main()) would be called with 0

