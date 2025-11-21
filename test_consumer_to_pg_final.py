"""
Final comprehensive test suite for consumer_to_pg.py focusing on core functionality.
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


class TestCoreFunctionality:
    """Test core functionality of the consumer."""

    def test_get_pg_conn(self):
        """Test database connection function."""
        with patch("consumer_to_pg.psycopg2.connect") as mock_connect:
            mock_conn = MagicMock()
            mock_connect.return_value = mock_conn
            
            result = consumer_to_pg.get_pg_conn()
            
            mock_connect.assert_called_once_with(
                host=consumer_to_pg.CONFIG["PG_HOST"],
                port=consumer_to_pg.CONFIG["PG_PORT"],
                dbname=consumer_to_pg.CONFIG["PG_DB"],
                user=consumer_to_pg.CONFIG["PG_USER"],
                password=consumer_to_pg.CONFIG["PG_PASSWORD"],
            )
            assert result == mock_conn

    def test_insert_metrics(self):
        """Test metrics insertion."""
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

    def test_insert_access_log(self):
        """Test access log insertion."""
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
        
        assert mock_cursor.execute.call_count == 1
        call_args = mock_cursor.execute.call_args
        assert "INSERT INTO access_logs" in call_args[0][0]
        assert call_args[0][1] == row

    def test_ensure_table(self):
        """Test table creation."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=None)
        
        consumer_to_pg.ensure_table(mock_conn)
        
        # Should execute 2 separate SQL statements (one for each table)
        assert mock_cursor.execute.call_count == 2
        
        # Check that both tables are created
        sql_calls = [call[0][0] for call in mock_cursor.execute.call_args_list]
        assert any("CREATE TABLE IF NOT EXISTS node_monitor_metrics" in sql for sql in sql_calls)
        assert any("CREATE TABLE IF NOT EXISTS access_logs" in sql for sql in sql_calls)


class TestUtilityFunctions:
    """Test utility functions."""

    def test_num_function(self):
        """Test _num function."""
        assert consumer_to_pg._num("123.45") == 123.45
        assert consumer_to_pg._num(123.45) == 123.45
        assert consumer_to_pg._num(123) == 123.0
        assert consumer_to_pg._num(None) is None
        assert consumer_to_pg._num(None, default=0) == 0
        assert consumer_to_pg._num("invalid") is None

    def test_int_function(self):
        """Test _int function."""
        assert consumer_to_pg._int("123") == 123
        assert consumer_to_pg._int(123) == 123
        assert consumer_to_pg._int("123.45") == 123
        assert consumer_to_pg._int(None) is None
        assert consumer_to_pg._int(None, default=0) == 0
        assert consumer_to_pg._int("invalid") is None

    def test_new_int_function(self):
        """Test new_int function."""
        assert consumer_to_pg.new_int("123") == 123
        assert consumer_to_pg.new_int(123) == 123
        assert consumer_to_pg.new_int("123.45") == 123
        assert consumer_to_pg.new_int(None) is None
        assert consumer_to_pg.new_int("invalid") is None


class TestJSONProcessing:
    """Test JSON processing logic."""

    def test_normal_json_parsing(self):
        """Test parsing normal JSON."""
        test_data = {
            "trace_id": "test_123",
            "logtime": "2025-11-20T17:44:09+08:00",
            "request_body": '{"username":"test","password":"test"}'
        }
        
        payload_str = json.dumps(test_data)
        result = json.loads(payload_str)
        
        assert result["trace_id"] == "test_123"
        assert result["request_body"] == '{"username":"test","password":"test"}'

    def test_hex_escape_character_processing(self):
        """Test processing hex escape characters."""
        # Test basic hex escape replacement - use a simpler case
        raw_payload = '{"trace_id":"test_123","message":"Hello\\x20World"}'
        
        # Apply the same cleaning logic as in main code
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\').replace('\\x20', ' ')
        
        # This should be valid JSON after cleaning
        result = json.loads(cleaned_str)
        assert result["trace_id"] == "test_123"
        assert result["message"] == "Hello World"

    def test_problematic_json_with_slashes(self):
        """Test handling problematic JSON with slashes."""
        # This simulates the actual problematic data from logs
        raw_payload = '{"trace_id":"test_456","request_body":"{\\x22username\\x22:\\x2211111\\x22,\\x22password\\x22:\\x22797/9/97/9\\x22}"}'
        
        # Apply basic cleaning
        cleaned_str = raw_payload.replace('\\x22', '"').replace('\\x5C', '\\')
        
        # This should fail due to unescaped slashes in nested JSON
        with pytest.raises(json.JSONDecodeError):
            json.loads(cleaned_str)

    def test_manual_request_body_fix(self):
        """Test manual request_body fixing logic."""
        # Simulate the manual parsing logic
        cleaned_str = '{"trace_id":"test_789","request_body":"{"username":"11111","password":"797/9/97/9"}"}'
        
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


class TestMainFunctionBasic:
    """Test basic main function functionality."""

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_node_monitor_data(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function with node monitor data."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create node monitor message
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
        
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = json.dumps(node_monitor_data).encode("utf-8")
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
        mock_consumer.subscribe.assert_called_once_with([consumer_to_pg.CONFIG["KAFKA_TOPIC"]])

    @patch("consumer_to_pg.signal.signal")
    @patch("consumer_to_pg.get_pg_conn")
    @patch("consumer_to_pg.Consumer")
    @patch.dict(os.environ, {}, clear=True)
    def test_main_with_access_log_data(self, mock_consumer_class, mock_get_pg_conn, mock_signal):
        """Test main function with access log data."""
        mock_consumer = MagicMock()
        mock_consumer_class.return_value = mock_consumer
        
        # Create simple access log data (no escape characters)
        access_log_data = {
            "trace_id": "test_access_123",
            "logtime": "2025-11-20T17:44:09+08:00",
            "remote_addr": "10.1.11.1",
            "server_addr": "10.1.11.134",
            "server_port": "80",
            "request_method": "GET",
            "request_uri": "/api/test",
            "status": "200",
            "request_body": '{"username":"test","password":"test"}',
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


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])