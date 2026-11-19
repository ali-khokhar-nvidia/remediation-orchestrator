# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

def on_mqtt_single(topic):
    """Wait for one MQTT message.

    Args:
        topic: string, the MQTT topic to listen on

    Returns:
        string: received message payload.
    """
    result = patterns.select("mqtt single", {
        mqtt.on_topic(topic): lambda p: p.value,
    })
    return result

register_workflow(on_mqtt_single)

def on_mqtt_collect(topic, count):
    """Collect MQTT messages until count is reached or the deadline fires.

    Args:
        topic: string, the MQTT topic to listen on
        count: int, number of messages to collect before returning

    Returns:
        list: workflow result.
    """
    messages = []

    def handler(p):
        messages.append(p.value)
        if len(messages) >= count:
            return patterns.halt
        return "listen"

    patterns.select("mqtt collect", {
        mqtt.on_topic(topic): lambda p: handler(p),
        patterns.deadline("15s"): lambda p: patterns.halt,
    }, until = patterns.halt)

    return messages

register_workflow(on_mqtt_collect)

def on_mqtt_burst(topic, count):
    """Collect a back-to-back burst of MQTT messages.

    Args:
        topic: string, the MQTT topic to listen on
        count: int, number of messages to collect before returning

    Returns:
        list: workflow result.
    """
    messages = []

    def handler(p):
        messages.append(p.value)
        if len(messages) >= count:
            return patterns.halt
        return "listen"

    patterns.select("mqtt burst", {
        mqtt.on_topic(topic): lambda p: handler(p),
        patterns.deadline("60s"): lambda p: patterns.halt,
    }, until = patterns.halt)

    return messages

register_workflow(on_mqtt_burst)
