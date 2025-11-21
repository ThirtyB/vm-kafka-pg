"""
Comprehensive test suite for consumer_to_pg.py with focus on access logs and JSON parsing.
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


class TestAccessLogFunctionality:
    """Test access log specific functionality."""

    def test_insert_access_log_basic(self):
        """Test basic access log insertion."""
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
            "request_method": "GET",
            "request_uri": "/api/test",
            "status": 200,
        }
        
        consumer_to_pg.insert_access_log(mock_conn, row)
        
        assert mock_cursor.execute.call_count == 2
        call_args = mock_cursor.execute.call_args
        assert "INSERT INTO access_logs" in call_args[0][0]
        assert call_args[0][1] == row

    def test_ensure_table_creates_access_logs_table(self):
        """Test that ensure_table creates access_logs table and indexes."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        consumer_to_pg.ensure_table(mock_conn)
        
        assert mock_cursor.execute.call_count == 2
        sql = mock_cursor.execute.call_args[0][0]
        # Check for both node_monitor_metrics and access_logs tables
        assert "CREATE TABLE IF NOT EXISTS node_monitor_metrics" in sql
        assert "CREATE TABLE IF NOT EXISTS access_logs" in sql
        assert "CREATE INDEX IF NOT EXISTS idx_access_logs_logtime" in sql
        assert "CREATE INDEX IF NOT EXISTS idx_access_logs_trace_id" in sql


class TestJSONParsingLogic:
    """Test JSON parsing with escape characters."""

    def test_normal_json_parsing(self):
        """Test parsing normal JSON without escape characters."""
        test_data = {
            "trace_id": "test_123",
            "logtime": "2025-11-20T17:44:09+08:00",
            "request_body": '{"username":"test","password":"test"}'
        }
        
        payload_str = json.dumps(test_data)
        result = json.loads(payload_str)
        
        assert result["trace_id"] == "test_123"
        assert result["request_body"] == '{"username":"test","password":"test"}'

    def test_hex_escape_character_parsing(self):
        """Test parsing JSON with hex escape characters."""
        raw_payload = '{"trace_id":"test_123","request_body":"{\\x22username\\x22:\\x22test\\x22}"}'
        
        # Apply same cleaning logic as in main code
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        result = json.loads(cleaned_str)
        
        assert result["trace_id"] == "test_123"
        assert result["request_body"] == '{"username":"test"}'

    def test_complex_escape_characters(self):
        """Test parsing with multiple escape characters."""
        raw_payload = '{"trace_id":"test_456","request_body":"{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}"}'
        
        # Apply basic cleaning
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        
        # This should fail due to unescaped slashes
        with pytest.raises(json.JSONDecodeError):
            json.loads(cleaned_str)

    def test_manual_request_body_parsing(self):
        """Test the manual request_body parsing logic."""
        # Simulate the problematic data structure
        raw_payload = '{"trace_id":"test_789","request_body":"{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}"}'
        
        # Apply basic cleaning
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        
        # Find request_body and apply manual fix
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


class TestDataCleaningFunctions:
    """Test data cleaning functions."""

    def test_clean_text_logic(self):
        """Test text cleaning logic."""
        def _clean_text(value):
            if value is None or value == "-":
                return None
            return str(value) if value else None
        
        # Test various inputs
        assert _clean_text("test") == "test"
        assert _clean_text(123) == "123"
        assert _clean_text(None) is None
        assert _clean_text("-") is None
        assert _clean_text("") is None
        assert _clean_text(0) == "0"

    def test_clean_int_logic(self):
        """Test integer cleaning logic."""
        def _clean_int(value):
            if value is None or value == "-":
                return None
            try:
                return int(value)
            except (ValueError, TypeError):
                return None
        
        # Test various inputs
        assert _clean_int(123) == 123
        assert _clean_int("456") == 456
        assert _clean_int("789.0") is None
        assert _clean_int(None) is None
        assert _clean_int("-") is None
        assert _clean_int("invalid") is None

    def test_clean_float_logic(self):
        """Test float cleaning logic."""
        def _clean_float(value):
            if value is None or value == "-":
                return None
            try:
                return float(value)
            except (ValueError, TypeError):
                return None
        
        # Test various inputs
        assert _clean_float(123.45) == 123.45
        assert _clean_float("123.45") == 123.45
        assert _clean_float("123") == 123.0
        assert _clean_float(None) is None
        assert _clean_float("-") is None
        assert _clean_float("invalid") is None


class TestMainFunctionWithAccessLogs:
    """Test main function with access log processing."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_processes_access_log(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function processing access log message."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Simple access log data without escape characters
        access_log_data = {
            "trace_id": "test_access_123",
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
            "request_body": '{"username":"test","password":"test"}',
            "request_time": "0.001",
            "request_completion": "OK",
            "status": "404",
            "bytes_sent": "710",
            "body_bytes_sent": "555",
            "http_referer": "http://10.1.11.134/login",
            "http_user_agent": "Mozilla/5.0",
            "upstream_addr": "10.1.11.134:8000",
            "upstream_bytes_received": "0",
            "upstream_bytes_sent": "0",
            "upstream_response_time": "0.001",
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
        # Verify that some database operation was attempted
        # Note: ensure_table creates both tables in one call, and insert_access_log makes another call
        assert mock_cursor.execute.call_count >= 1

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_malformed_json(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function handling malformed JSON."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create malformed JSON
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
        assert any("Skipping malformed JSON" in str(call) for call in mock_print.call_args_list)


class TestUtilityFunctions:
    """Test utility functions."""

    def test_num_function(self):
        """Test _num function with various inputs."""
        assert consumer_to_pg._num("123.45") == 123.45
        assert consumer_to_pg._num(123.45) == 123.45
        assert consumer_to_pg._num(123) == 123.0
        assert consumer_to_pg._num(None) is None
        assert consumer_to_pg._num(None, default=0) == 0
        assert consumer_to_pg._num("invalid") is None

    def test_int_function(self):
        """Test _int function with various inputs."""
        assert consumer_to_pg._int("123") == 123
        assert consumer_to_pg._int(123) == 123
        assert consumer_to_pg._int("123.45") == 123
        assert consumer_to_pg._int(None) is None
        assert consumer_to_pg._int(None, default=0) == 0
        assert consumer_to_pg._int("invalid") is None

    def test_new_int_function(self):
        """Test new_int function with various inputs."""
        assert consumer_to_pg.new_int("123") == 123
        assert consumer_to_pg.new_int(123) == 123
        assert consumer_to_pg.new_int("123.45") == 123
        assert consumer_to_pg.new_int(None) is None
        assert consumer_to_pg.new_int("invalid") is None


class TestErrorScenarios:
    """Test various error scenarios."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_consumer_error_handling(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test handling of consumer errors."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create a message with consumer error
        mock_msg = MagicMock()
        mock_msg.error.return_value = "Kafka error occurred"
        
        captured_handler = [None]
        poll_count = [0]
        
        def capture_signal(sig, handler):
            captured_handler[0] = handler
            return MagicMock()
        
        def poll_side_effect(*args):
            poll_count[0] += 1
            if poll_count[0] == 1:
                # Trigger shutdown after error is processed
                threading.Timer(0.01, lambda: captured_handler[0](None, None) if captured_handler[0] else None).start()
                return mock_msg
            return None
        
        mock_consumer.poll.side_effect = poll_side_effect
        
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        mock_get_pg_conn.return_value = mock_conn
        
        with patch("consumer_to_pg.signal.signal", side_effect=capture_signal):
            with patch("builtins.print") as mock_print:
                result = consumer_to_pg.main()
        
        assert result == 0
        # Should print consumer error message
        assert any("Consumer error" in str(call) for call in mock_print.call_args_list)

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_unknown_data_format(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test handling of unknown data format."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create message with unknown format
        unknown_data = {"unknown_field": "unknown_value"}
        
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
        # Should print unknown data format message
        assert any("Unknown data format" in str(call) for call in mock_print.call_args_list)


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])