"""
Enhanced test suite for consumer_to_pg.py with comprehensive coverage for access logs and JSON parsing.
"""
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


class TestAccessLogInsertion:
    """Test access log insertion functionality."""

    def test_insert_access_log(self):
        """Test insert_access_log inserts data correctly."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        row = {
            "trace_id": "test_trace_123",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "server_addr": "10.1.11.134",
            "server_port": 80,
            "ssl_protocol": "-",
            "connection": "42",
            "connection_requests": 1,
            "connection_time": 0.001,
            "request_method": "GET",
            "request_uri": "/api/auth/login",
            "server_protocol": "HTTP/1.1",
            "request_body": '{"username":"test","password":"test"}',
            "request_time": 0.001,
            "request_completion": "OK",
            "status": 404,
            "bytes_sent": 710,
            "body_bytes_sent": 555,
            "http_referer": "http://10.1.11.134/login",
            "http_user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "upstream_addr": "10.1.11.134:8000, 10.1.11.132:8000",
            "upstream_bytes_received": "0, 0",
            "upstream_bytes_sent": "0, 0",
            "upstream_response_time": "0.001, 0.000",
            "upstream_connect_time": "-",
        }
        
        consumer_to_pg.insert_access_log(mock_conn, row)
        
        assert mock_cursor.execute.call_count == 1
        call_args = mock_cursor.execute.call_args
        assert "INSERT INTO access_logs" in call_args[0][0]
        assert call_args[0][1] == row

    def test_insert_access_log_with_null_values(self):
        """Test insert_access_log with null/None values."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        row = {
            "trace_id": "test_trace_456",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "server_addr": None,  # Test null value
            "server_port": None,
            "ssl_protocol": None,
            "connection": None,
            "connection_requests": None,
            "connection_time": None,
            "request_method": "GET",
            "request_uri": "/api/test",
            "server_protocol": "HTTP/1.1",
            "request_body": None,
            "request_time": None,
            "request_completion": None,
            "status": 200,
            "bytes_sent": None,
            "body_bytes_sent": None,
            "http_referer": None,
            "http_user_agent": None,
            "upstream_addr": None,
            "upstream_bytes_received": None,
            "upstream_bytes_sent": None,
            "upstream_response_time": None,
            "upstream_connect_time": None,
        }
        
        consumer_to_pg.insert_access_log(mock_conn, row)
        
        assert mock_cursor.execute.call_count == 1
        call_args = mock_cursor.execute.call_args
        assert "INSERT INTO access_logs" in call_args[0][0]
        assert call_args[0][1] == row


class TestJSONParsing:
    """Test JSON parsing with escape characters."""

    def test_json_parsing_without_escape_chars(self):
        """Test parsing normal JSON without escape characters."""
        test_data = {
            "trace_id": "test_123",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "request_body": '{"username":"test","password":"test"}'
        }
        
        payload_str = json.dumps(test_data)
        result = json.loads(payload_str)
        
        assert result["trace_id"] == "test_123"
        assert result["request_body"] == '{"username":"test","password":"test"}'

    def test_json_parsing_with_escape_chars(self):
        """Test parsing JSON with hex escape characters."""
        # This simulates the actual problematic data
        raw_payload = '{"trace_id":"test_123","logtime":"2025-11-20T17:44:09+08:00","request_body":"{\\x22username\\x22:\\x22test\\x22}"}'
        
        # Apply the same cleaning logic as in the main code
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        result = json.loads(cleaned_str)
        
        assert result["trace_id"] == "test_123"
        assert result["request_body"] == '{"username":"test"}'

    def test_json_parsing_with_slash_in_password(self):
        """Test parsing JSON with slash characters in password field."""
        raw_payload = '{"trace_id":"test_456","request_body":"{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}"}'
        
        # Apply basic cleaning
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        
        # This should still fail because of unescaped slashes in nested JSON
        with pytest.raises(json.JSONDecodeError):
            json.loads(cleaned_str)

    def test_manual_request_body_fix(self):
        """Test the manual request_body fixing logic."""
        raw_payload = '{"trace_id":"test_789","request_body":"{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}"}'
        
        # Apply basic cleaning
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        
        # Find and fix request_body manually (simulate the main logic)
        body_start = cleaned_str.find('"request_body":"')
        if body_start != -1:
            body_start += len('"request_body":"')
            
            # Manual parsing logic from main code
            i = body_start
            brace_count = 0
            escape_next = False
            
            while i < len(cleaned_str):
                char = cleaned_str[i]
                
                if escape_next:
                    escape_next = False
                elif char == '\\':
                    escape_next = True
                elif char == '"':
                    if brace_count == 0:
                        break
                elif char == '{':
                    brace_count += 1
                elif char == '}':
                    brace_count -= 1
                
                i += 1
            
            if i < len(cleaned_str):
                body_content = cleaned_str[body_start:i]
                body_escaped = body_content.replace('"', '\\"').replace('/', '\\/')
                
                before = cleaned_str[:body_start]
                after = cleaned_str[i:]
                fixed_str = before + body_escaped + after
                
                result = json.loads(fixed_str)
                assert result["trace_id"] == "test_789"
                assert "797/9/97/9" in result["request_body"]

    def test_edge_case_empty_request_body(self):
        """Test handling of empty request_body."""
        test_cases = [
            '{"trace_id":"test","request_body":""}',
            '{"trace_id":"test","request_body":"{}"}',
            '{"trace_id":"test","request_body":null}',
        ]
        
        for payload in test_cases:
            result = json.loads(payload)
            assert result["trace_id"] == "test"
            # All should be valid JSON


class TestDataCleaning:
    """Test data cleaning functions for access logs."""

    def test_clean_text_function(self):
        """Test the _clean_text function logic."""
        def _clean_text(value):
            if value is None or value == "-":
                return None
            return str(value) if value else None
        
        # Test normal values
        assert _clean_text("test") == "test"
        assert _clean_text(123) == "123"
        
        # Test edge cases
        assert _clean_text(None) is None
        assert _clean_text("-") is None
        assert _clean_text("") == ""
        assert _clean_text(0) == "0"

    def test_clean_int_function(self):
        """Test the _clean_int function logic."""
        def _clean_int(value):
            if value is None or value == "-":
                return None
            try:
                return int(value)
            except (ValueError, TypeError):
                return None
        
        # Test normal values
        assert _clean_int(123) == 123
        assert _clean_int("456") == 456
        assert _clean_int("789.0") == 789  # Float string
        
        # Test edge cases
        assert _clean_int(None) is None
        assert _clean_int("-") is None
        assert _clean_int("invalid") is None
        assert _clean_int("") is None

    def test_clean_float_function(self):
        """Test the _clean_float function logic."""
        def _clean_float(value):
            if value is None or value == "-":
                return None
            try:
                return float(value)
            except (ValueError, TypeError):
                return None
        
        # Test normal values
        assert _clean_float(123.45) == 123.45
        assert _clean_float("123.45") == 123.45
        assert _clean_float("123") == 123.0
        
        # Test edge cases
        assert _clean_float(None) is None
        assert _clean_float("-") is None
        assert _clean_float("invalid") is None
        assert _clean_float("") is None


class TestMainWithAccessLogs:
    """Test main function with access log processing."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_access_log_message(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function processing access log message."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create access log message with escape characters
        access_log_data = {
            "trace_id": "1763631849.625.87f512ae16ee7774ccc79a1e3d7023eb",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "server_addr": "10.1.11.134",
            "server_port": "80",
            "ssl_protocol": "-",
            "connection": "42",
            "connection_requests": "1",
            "connection_time": "0.001",
            "request_method": "GET",
            "request_uri": "/api/auth/login",
            "server_protocol": "HTTP/1.1",
            "request_body": "{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}",
            "request_time": "0.001",
            "request_completion": "OK",
            "status": "404",
            "bytes_sent": "710",
            "body_bytes_sent": "555",
            "http_referer": "http://10.1.11.134/login",
            "http_user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "upstream_addr": "10.1.11.134:8000, 10.1.11.132:8000",
            "upstream_bytes_received": "0, 0",
            "upstream_bytes_sent": "0, 0",
            "upstream_response_time": "0.000, 0.001",
            "upstream_connect_time": "-",
        }
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps(access_log_data).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        # Setup shutdown handling
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0
        # Verify that access log insertion was attempted
        assert mock_cursor.execute.call_count >= 1

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_mixed_message_types(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function processing both node monitor and access log messages."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Node monitor message
        node_monitor_data = {
            "node_monitor_info": {
                "ip": "192.168.1.1",
                "timestamp": 1234567890,
                "cpu": {"cpu_usr": 10.5, "cpu_sys": 5.2, "cpu_iow": 1.0},
                "memory": {"total": 1000, "free": 500, "buff": 100, "cache": 200},
                "swap": {"total": 2000, "used": 100, "swap_in": 10, "swap_out": 20, "system_in": 30, "system_cs": 40},
                "disk": {"name": "sda", "total": 5000, "used": 2000, "used_percent": 40.0, "iops": 100, "disk_r": 50, "disk_w": 50},
                "network": {"rx_kbytes": 1000.0, "tx_kbytes": 500.0, "rx_kbps": 100.0, "tx_kbps": 50.0},
                "version": "1.0",
            }
        }
        
        # Access log message
        access_log_data = {
            "trace_id": "test_access_log",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "request_body": '{"test":"data"}',
        }
        
        mock_msg1 = MagicMock()
        mock_msg1.error.return_value = None
        mock_msg1.value.return_value = json.dumps(node_monitor_data).encode("utf-8")
        mock_msg1.offset.return_value = 123
        mock_msg1.partition.return_value = 0
        
        mock_msg2 = MagicMock()
        mock_msg2.error.return_value = None
        mock_msg2.value.return_value = json.dumps(access_log_data).encode("utf-8")
        mock_msg2.offset.return_value = 124
        mock_msg2.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                return mock_msg1  # Node monitor message
            elif poll_count[0] == 2:
                # Trigger shutdown after second message
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg2  # Access log message
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should have executed both node monitor and access log inserts
        assert mock_cursor.execute.call_count >= 2


class TestErrorHandling:
    """Test error handling scenarios."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_malformed_json(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function handling malformed JSON messages."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create malformed JSON message
        malformed_json = b'{"trace_id":"test","incomplete": json'
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = malformed_json
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print") as mock_print:
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should print error message for malformed JSON
        mock_print.assert_any_call("Skipping malformed JSON")

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_unknown_data_format(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function handling unknown data format."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create message with unknown format
        unknown_data = {"unknown_field": "unknown_value", "another_field": 123}
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps(unknown_data).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print") as mock_print:
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should print error message for unknown data format
        mock_print.assert_any_call("Unknown data format, skipping: ['unknown_field', 'another_field']")

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_non_dict_data(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function handling non-dict data."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create non-dict data (e.g., a string or list)
        non_dict_data = "this is not a dict"
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps(non_dict_data).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print") as mock_print:
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should print error message for non-dict data
        mock_print.assert_any_call("Skipping non-dict data")


class TestReconnectWithAccessLogs:
    """Test reconnection logic with access log processing."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_reconnect_during_access_log_insertion(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test reconnection when access log insertion fails."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        access_log_data = {
            "trace_id": "test_reconnect",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "request_body": '{"test":"data"}',
        }
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps(access_log_data).encode("utf-8")
        mock_msg.offset.return_value = 123
        mock_msg.partition.return_value = 0
        
        # Setup connection failure and recovery
        mock_conn1 = MagicMock()
        mock_conn2 = MagicMock()
        mock_cursor1 = MagicMock()
        mock_cursor2 = MagicMock()
        
        # First connection fails during access log insertion
        mock_cursor1.__enter__.return_value = MagicMock()
        def raise_connection_error(*args):
            raise OperationalError("connection closed")
        mock_cursor1.__enter__.return_value.execute.side_effect = raise_connection_error
        mock_cursor1.__exit__ = MagicMock(return_value=None)
        
        # Second connection succeeds
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cursor2
        mock_conn2.__enter__ = MagicMock(return_value=mock_conn2)
        mock_conn2.__exit__ = MagicMock(return_value=None)
        
        mock_conn1.cursor.return_value = mock_cursor1
        mock_conn1.__enter__ = MagicMock(return_value=mock_conn1)
        mock_conn1.__exit__ = MagicMock(return_value=None)
        
        mock_get_pg_conn.side_effect = [mock_conn1, mock_conn2]
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after message is processed
                threading.Timer(0.05, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print"):
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should have attempted reconnection
        assert mock_get_pg_conn.call_count == 2


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])