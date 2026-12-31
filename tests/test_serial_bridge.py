from __future__ import annotations

import json
import signal
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from mqtty.serial_bridge import (
    DEVICE_SERIAL_INPUT_TOPIC,
    MQTTBridgeConfig,
    SerialBridge,
    SerialBridgeConfig,
    SerialPortState,
    extract_port_name,
    install_signal_handlers,
    join_topic_path,
    load_config,
    load_config_with_fallback,
    split_topic_path,
    usb_allowed,
)


class SerialBridgeHelpersTests(unittest.TestCase):
    def test_split_topic_path(self) -> None:
        self.assertEqual(split_topic_path('/a//b/c/'), ('a', 'b', 'c'))

    def test_join_topic_path(self) -> None:
        self.assertEqual(join_topic_path('/testbench/', '/mark-pantry/', 'port0', '/device_serial_output'), 'testbench/mark-pantry/port0/device_serial_output')

    def test_extract_port_name_matches_topic_base(self) -> None:
        topic = 'testbench/mark-pantry/platform-ci_hdrc.1-usb-0:1.4.3.2:1.0/device_serial_input'
        self.assertEqual(
            extract_port_name(topic, 'testbench/mark-pantry'),
            'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0',
        )

    def test_extract_port_name_rejects_nonmatching_suffix(self) -> None:
        topic = 'testbench/mark-pantry/platform-ci_hdrc.1-usb-0:1.4.3.2:1.0/device_serial_output'
        self.assertIsNone(extract_port_name(topic, 'testbench/mark-pantry'))

    def test_usb_allowed_with_none_allow_list(self) -> None:
        self.assertTrue(usb_allowed('1a86', '7523', None))

    def test_usb_allowed_with_wildcard_and_exact_entries(self) -> None:
        allow = (('1a86', '7523'), ('0403', '*'))
        self.assertTrue(usb_allowed('1a86', '7523', allow))
        self.assertTrue(usb_allowed('0403', '6001', allow))
        self.assertFalse(usb_allowed('10c4', 'ea60', allow))

    def test_usb_exclude_takes_precedence_over_usb_match(self) -> None:
        allow = (('0403', '*'), ('10c4', 'ea60'))
        exclude = (('0403', '6010'), ('*', 'ea60'))
        self.assertFalse(usb_allowed('0403', '6010', allow, exclude))
        self.assertFalse(usb_allowed('10c4', 'ea60', allow, exclude))
        self.assertTrue(usb_allowed('0403', '6001', allow, exclude))
        self.assertFalse(usb_allowed('1a86', '7523', allow, exclude))


class SerialBridgeConfigTests(unittest.TestCase):
    def test_load_config_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / 'bridge.toml'
            path.write_text('[mqtt]\n', encoding='utf-8')
            cfg = load_config(path)

        self.assertEqual(cfg.mqtt.host, 'localhost')
        self.assertEqual(cfg.mqtt.port, 1883)
        self.assertEqual(cfg.mqtt.topic_base, 'testbench')
        self.assertIsNone(cfg.usb_match)
        self.assertEqual(cfg.usb_exclude, ())

    def test_load_config_reads_usb_exclude_without_usb_match(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / 'bridge.toml'
            path.write_text(
                '[[usb_exclude]]\n'
                'vid = "35B0"\n'
                'pid = "0001"\n'
                '[[usb_exclude]]\n'
                'vid = "1A86"\n',
                encoding='utf-8',
            )
            cfg = load_config(path)

        self.assertEqual(cfg.usb_exclude, (('35b0', '0001'), ('1a86', '*')))
        self.assertFalse(usb_allowed('35b0', '0001', cfg.usb_match, cfg.usb_exclude))
        self.assertTrue(usb_allowed('35b0', '0000', cfg.usb_match, cfg.usb_exclude))
        self.assertFalse(usb_allowed('1a86', '7523', cfg.usb_match, cfg.usb_exclude))

    def test_load_config_reads_usb_match_list(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / 'bridge.toml'
            path.write_text(
                '[mqtt]\n'
                'host = "mqtt.example.com"\n'
                'port = 1885\n'
                'topic_base = "testbench/mark-pantry"\n'
                '\n'
                '[[usb_match]]\n'
                'vid = "1A86"\n'
                'pid = "7523"\n'
                '\n'
                '[[usb_match]]\n'
                'vid = "0403"\n'
                'pid = "*"\n',
                encoding='utf-8',
            )
            cfg = load_config(path)

        self.assertEqual(cfg.mqtt.host, 'mqtt.example.com')
        self.assertEqual(cfg.mqtt.port, 1885)
        self.assertEqual(cfg.mqtt.topic_base, 'testbench/mark-pantry')
        self.assertEqual(cfg.usb_match, (('1a86', '7523'), ('0403', '*')))

    def test_load_config_reads_serial_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / 'bridge.toml'
            path.write_text(
                '[mqtt]\n'
                'topic_base = "testbench/mark-pantry"\n'
                '\n'
                '[serial_aliases]\n'
                '"platform-ci_hdrc.1-usb-0:1.4.3.2:1.0" = "/dev/ttyACM0"\n',
                encoding='utf-8',
            )
            cfg = load_config(path)

        self.assertEqual(
            cfg.serial_aliases,
            {'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0': '/dev/ttyACM0'},
        )

    def test_load_config_with_fallback_prefers_first_existing_path(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            first = Path(temp_dir) / 'first.toml'
            second = Path(temp_dir) / 'second.toml'
            second.write_text('[mqtt]\nhost = "h2"\n', encoding='utf-8')
            first.write_text('[mqtt]\nhost = "h1"\n', encoding='utf-8')

            cfg, used_path = load_config_with_fallback(first)

        self.assertEqual(used_path, first)
        self.assertEqual(cfg.mqtt.host, 'h1')

    def test_load_config_with_fallback_raises_when_no_default_exists(self) -> None:
        with self.assertRaises(FileNotFoundError):
            load_config_with_fallback(Path('/definitely/not/here/mqtty-serial-bridge.toml'))

    def test_device_serial_input_topic_name_constant(self) -> None:
        self.assertEqual(DEVICE_SERIAL_INPUT_TOPIC, 'device_serial_input')


class _EqZeroNoInt:
    def __eq__(self, other: object) -> bool:
        return other == 0

    def __str__(self) -> str:
        return 'Success'


class SerialBridgeMQTTTests(unittest.TestCase):
    def test_mqtt_connect_accepts_non_int_reason_code(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        mqtt_client = MagicMock()
        bridge.mqtt_client = mqtt_client

        bridge.mqtt_connect()

        callback = bridge.mqtt_client.on_connect
        callback_client = MagicMock()
        callback(callback_client, None, {}, _EqZeroNoInt(), None)

        callback_client.subscribe.assert_called_once_with(
            [
                ('testbench/mark-desktop/+/device_serial_input', 0),
                ('testbench/mark-desktop/+/_mqtty/control', 0),
            ]
        )

    def test_port_alias_prefers_config_then_alias_file_then_real_path(self) -> None:
        port = 'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0'

        with tempfile.TemporaryDirectory() as temp_dir:
            serial_base = Path(temp_dir)
            alias_file = serial_base / f'{port}.alias'
            alias_file.write_text('/dev/ttyACM0\n', encoding='utf-8')

            cfg = SerialBridgeConfig(
                mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
                usb_match=None,
            )
            bridge = SerialBridge(cfg, serial_base_path=serial_base)
            self.assertEqual(bridge.port_alias(port, '/dev/ttyUSB9'), '/dev/ttyACM0')

            override_cfg = SerialBridgeConfig(
                mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
                usb_match=None,
                serial_aliases={port: 'console'},
            )
            override_bridge = SerialBridge(override_cfg, serial_base_path=serial_base)
            self.assertEqual(override_bridge.port_alias(port, '/dev/ttyUSB9'), 'console')

            alias_file.unlink()
            self.assertEqual(bridge.port_alias(port, '/dev/ttyUSB9'), '/dev/ttyUSB9')

    def test_list_candidate_ports_ignores_alias_files(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            serial_base = Path(temp_dir)
            (serial_base / 'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0').touch()
            (serial_base / 'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0.alias').touch()

            cfg = SerialBridgeConfig(
                mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
                usb_match=None,
            )
            bridge = SerialBridge(cfg, serial_base_path=serial_base)

            self.assertEqual(bridge._list_candidate_ports(), {'platform-ci_hdrc.1-usb-0:1.4.3.2:1.0'})

    def test_excluded_port_is_ignored_before_opening(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/serial'),
            usb_match=None,
            usb_exclude=(('35b0', '0001'),),
        )
        bridge = SerialBridge(cfg)
        with (
            patch('mqtty.serial_bridge.vid_pid_from_symlink', return_value=('35b0', '0001')),
            patch.object(bridge, 'start_serial_thread') as start,
        ):
            bridge._handle_new_port('port-a')

        start.assert_not_called()
        self.assertIn('port-a', bridge.ignored_ports)
        self.assertFalse(bridge.opened_real_devices)

    def test_publish_port_availability_is_retained_json(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        bridge.mqtt_client = MagicMock()

        bridge.publish_port_availability('port-a', '/dev/ttyACM0')

        bridge.mqtt_client.publish.assert_called_once()
        topic, payload = bridge.mqtt_client.publish.call_args.args
        self.assertEqual(topic, 'testbench/mark-desktop/port-a/_mqtty/available')
        self.assertEqual(
            json.loads(payload),
            {'port': 'port-a', 'alias': '/dev/ttyACM0', 'active': True, 'baud_rate': 115200},
        )
        self.assertTrue(bridge.mqtt_client.publish.call_args.kwargs['retain'])

    def test_activate_control_sets_requested_baud_and_returns_active_status(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        bridge.mqtt_client = MagicMock()
        connection = MagicMock()
        state = SerialPortState(
            connection=connection,
            thread=MagicMock(),
            serial_output_topic='testbench/mark-desktop/port-a/device_serial_output',
            real_device_path='/dev/ttyACM0',
            alias='/dev/ttyACM0',
        )
        bridge.serial_ports['port-a'] = state

        bridge.handle_control_message(
            'port-a',
            b'{"request_id":"request-1","command":"activate","baud_rate":9600}',
        )

        self.assertEqual(state.baud_rate, 9600)
        self.assertEqual(connection.baudrate, 9600)
        self.assertEqual(bridge.mqtt_client.publish.call_count, 2)
        availability_call, status_call = bridge.mqtt_client.publish.call_args_list
        self.assertEqual(json.loads(availability_call.args[1])['baud_rate'], 9600)
        self.assertEqual(status_call.args[0], 'testbench/mark-desktop/port-a/_mqtty/status')
        self.assertEqual(
            json.loads(status_call.args[1]),
            {'request_id': 'request-1', 'ok': True, 'active': True, 'baud_rate': 9600},
        )
        self.assertEqual(status_call.kwargs, {'qos': 1, 'retain': False})

    def test_clear_port_availability_clears_retained_topic(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        bridge.mqtt_client = MagicMock()

        bridge.clear_port_availability('port-a')

        bridge.mqtt_client.publish.assert_called_once_with(
            'testbench/mark-desktop/port-a/_mqtty/available',
            b'',
            retain=True,
        )

    def test_stop_serial_thread_clears_retained_availability(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        bridge.mqtt_client = MagicMock()
        connection = MagicMock()
        thread = MagicMock()
        state = SerialPortState(
            connection=connection,
            thread=thread,
            serial_output_topic='testbench/mark-desktop/port-a/device_serial_output',
            real_device_path='/dev/ttyACM0',
            alias='/dev/ttyACM0',
        )
        bridge.serial_ports['port-a'] = state
        bridge.opened_real_devices.add('/dev/ttyACM0')

        bridge.stop_serial_thread('port-a')

        thread.join.assert_called_once_with(timeout=2.0)
        connection.close.assert_called_once_with()
        self.assertNotIn('port-a', bridge.serial_ports)
        self.assertNotIn('/dev/ttyACM0', bridge.opened_real_devices)
        bridge.mqtt_client.publish.assert_called_once_with(
            'testbench/mark-desktop/port-a/_mqtty/available',
            b'',
            retain=True,
        )

    def test_install_signal_handlers_sets_stop_event(self) -> None:
        cfg = SerialBridgeConfig(
            mqtt=MQTTBridgeConfig(host='broker.local', port=1883, topic_base='testbench/mark-desktop'),
            usb_match=None,
        )
        bridge = SerialBridge(cfg)
        handlers: dict[int, object] = {}

        def capture_handler(signum: int, handler: object) -> None:
            handlers[signum] = handler

        with patch('mqtty.serial_bridge.signal.signal', side_effect=capture_handler):
            install_signal_handlers(bridge)

        self.assertIn(signal.SIGINT, handlers)
        self.assertIn(signal.SIGTERM, handlers)
        handler = handlers[signal.SIGTERM]
        assert callable(handler)

        handler(signal.SIGTERM, None)

        self.assertTrue(bridge.stop_event.is_set())


if __name__ == '__main__':
    unittest.main()
