{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": 1,
   "id": "404cb59b-87b6-4bfe-be8d-172267f8489c",
   "metadata": {},
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "/tmp/ipykernel_450/2003271752.py:4: DeprecationWarning: value_deserializer does not implement kafka.serializer.Deserializer\n",
      "  consumer = KafkaConsumer (\n"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "{'id': 0, 'name': 'Student-0'}\n",
      "{'id': 1, 'name': 'Student-1'}\n",
      "{'id': 2, 'name': 'Student-2'}\n",
      "{'id': 3, 'name': 'Student-3'}\n",
      "{'id': 4, 'name': 'Student-4'}\n",
      "{'id': 5, 'name': 'Student-5'}\n",
      "{'id': 6, 'name': 'Student-6'}\n",
      "{'id': 7, 'name': 'Student-7'}\n",
      "{'id': 8, 'name': 'Student-8'}\n",
      "{'id': 9, 'name': 'Student-9'}\n",
      "{'id': 0, 'name': 'Student-0'}\n",
      "{'id': 1, 'name': 'Student-1'}\n",
      "{'id': 2, 'name': 'Student-2'}\n",
      "{'id': 3, 'name': 'Student-3'}\n",
      "{'id': 4, 'name': 'Student-4'}\n",
      "{'id': 5, 'name': 'Student-5'}\n",
      "{'id': 6, 'name': 'Student-6'}\n",
      "{'id': 7, 'name': 'Student-7'}\n",
      "{'id': 8, 'name': 'Student-8'}\n",
      "{'id': 9, 'name': 'Student-9'}\n",
      "{'id': 0, 'name': 'Student-0'}\n",
      "{'id': 1, 'name': 'Student-1'}\n",
      "{'id': 2, 'name': 'Student-2'}\n",
      "{'id': 3, 'name': 'Student-3'}\n",
      "{'id': 4, 'name': 'Student-4'}\n",
      "{'id': 5, 'name': 'Student-5'}\n",
      "{'id': 6, 'name': 'Student-6'}\n",
      "{'id': 7, 'name': 'Student-7'}\n",
      "{'id': 8, 'name': 'Student-8'}\n",
      "{'id': 9, 'name': 'Student-9'}\n",
      "{'id': 0, 'name': 'Student-0'}\n",
      "{'id': 1, 'name': 'Student-1'}\n",
      "{'id': 2, 'name': 'Student-2'}\n",
      "{'id': 3, 'name': 'Student-3'}\n",
      "{'id': 4, 'name': 'Student-4'}\n",
      "{'id': 5, 'name': 'Student-5'}\n",
      "{'id': 6, 'name': 'Student-6'}\n",
      "{'id': 7, 'name': 'Student-7'}\n",
      "{'id': 8, 'name': 'Student-8'}\n",
      "{'id': 9, 'name': 'Student-9'}\n",
      "{'id': 0, 'name': 'Student-0'}\n",
      "{'id': 1, 'name': 'Student-1'}\n",
      "{'id': 2, 'name': 'Student-2'}\n",
      "{'id': 3, 'name': 'Student-3'}\n",
      "{'id': 4, 'name': 'Student-4'}\n",
      "{'id': 5, 'name': 'Student-5'}\n",
      "{'id': 6, 'name': 'Student-6'}\n",
      "{'id': 7, 'name': 'Student-7'}\n",
      "{'id': 8, 'name': 'Student-8'}\n",
      "{'id': 9, 'name': 'Student-9'}\n"
     ]
    },
    {
     "ename": "KeyboardInterrupt",
     "evalue": "",
     "output_type": "error",
     "traceback": [
      "\u001b[31m---------------------------------------------------------------------------\u001b[39m",
      "\u001b[31mKeyboardInterrupt\u001b[39m                         Traceback (most recent call last)",
      "\u001b[36mCell\u001b[39m\u001b[36m \u001b[39m\u001b[32mIn[1]\u001b[39m\u001b[32m, line 11\u001b[39m\n\u001b[32m      7\u001b[39m     auto_offset_reset=\u001b[33m\"earliest\"\u001b[39m,\n\u001b[32m      8\u001b[39m     value_deserializer=\u001b[38;5;28;01mlambda\u001b[39;00m x: json. loads(x.decode(\u001b[33m\"utf-8\"\u001b[39m))\n\u001b[32m      9\u001b[39m )\n\u001b[32m     10\u001b[39m \n\u001b[32m---> \u001b[39m\u001b[32m11\u001b[39m \u001b[38;5;28;01mfor\u001b[39;00m msg \u001b[38;5;28;01min\u001b[39;00m consumer:\n\u001b[32m     12\u001b[39m     print(msg.value)\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/consumer/group.py:1358\u001b[39m, in \u001b[36mKafkaConsumer.__next__\u001b[39m\u001b[34m(self)\u001b[39m\n\u001b[32m   1356\u001b[39m     \u001b[38;5;28mself\u001b[39m._iterator = \u001b[38;5;28mself\u001b[39m._message_generator_v2()\n\u001b[32m   1357\u001b[39m \u001b[38;5;28;01mtry\u001b[39;00m:\n\u001b[32m-> \u001b[39m\u001b[32m1358\u001b[39m     \u001b[38;5;28;01mreturn\u001b[39;00m \u001b[30;43mnext\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_iterator\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m   1359\u001b[39m \u001b[38;5;28;01mexcept\u001b[39;00m \u001b[38;5;167;01mStopIteration\u001b[39;00m:\n\u001b[32m   1360\u001b[39m     \u001b[38;5;28mself\u001b[39m._iterator = \u001b[38;5;28;01mNone\u001b[39;00m\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/consumer/group.py:1329\u001b[39m, in \u001b[36mKafkaConsumer._message_generator_v2\u001b[39m\u001b[34m(self)\u001b[39m\n\u001b[32m   1327\u001b[39m \u001b[38;5;28;01mdef\u001b[39;00m\u001b[38;5;250m \u001b[39m\u001b[34m_message_generator_v2\u001b[39m(\u001b[38;5;28mself\u001b[39m):\n\u001b[32m   1328\u001b[39m     timeout_ms = \u001b[32m1000\u001b[39m * \u001b[38;5;28mmax\u001b[39m(\u001b[32m0\u001b[39m, \u001b[38;5;28mself\u001b[39m._consumer_timeout - time.monotonic())\n\u001b[32m-> \u001b[39m\u001b[32m1329\u001b[39m     record_map = \u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mpoll\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43mtimeout_ms\u001b[39;49m\u001b[30;43m=\u001b[39;49m\u001b[30;43mtimeout_ms\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mupdate_offsets\u001b[39;49m\u001b[30;43m=\u001b[39;49m\u001b[30;43;01mFalse\u001b[39;49;00m\u001b[30;43m)\u001b[39;49m\n\u001b[32m   1330\u001b[39m     \u001b[38;5;28;01mfor\u001b[39;00m tp, records \u001b[38;5;129;01min\u001b[39;00m record_map.items():\n\u001b[32m   1331\u001b[39m         \u001b[38;5;66;03m# Generators are stateful, and it is possible that the tp / records\u001b[39;00m\n\u001b[32m   1332\u001b[39m         \u001b[38;5;66;03m# here may become stale during iteration -- i.e., we seek to a\u001b[39;00m\n\u001b[32m   1333\u001b[39m         \u001b[38;5;66;03m# different offset, pause consumption, or lose assignment.\u001b[39;00m\n\u001b[32m   1334\u001b[39m         \u001b[38;5;28;01mfor\u001b[39;00m record \u001b[38;5;129;01min\u001b[39;00m records:\n\u001b[32m   1335\u001b[39m             \u001b[38;5;66;03m# is_fetchable(tp) should handle assignment changes and offset\u001b[39;00m\n\u001b[32m   1336\u001b[39m             \u001b[38;5;66;03m# resets; for all other changes (e.g., seeks) we'll rely on the\u001b[39;00m\n\u001b[32m   1337\u001b[39m             \u001b[38;5;66;03m# outer function destroying the existing iterator/generator\u001b[39;00m\n\u001b[32m   1338\u001b[39m             \u001b[38;5;66;03m# via self._iterator = None\u001b[39;00m\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/consumer/group.py:827\u001b[39m, in \u001b[36mKafkaConsumer.poll\u001b[39m\u001b[34m(self, timeout_ms, max_records, update_offsets)\u001b[39m\n\u001b[32m    825\u001b[39m timer = Timer(timeout_ms)\n\u001b[32m    826\u001b[39m \u001b[38;5;28;01mwhile\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m \u001b[38;5;28mself\u001b[39m._closed:\n\u001b[32m--> \u001b[39m\u001b[32m827\u001b[39m     records = \u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_poll_once\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43mtimer\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mmax_records\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mupdate_offsets\u001b[39;49m\u001b[30;43m=\u001b[39;49m\u001b[30;43mupdate_offsets\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    828\u001b[39m     \u001b[38;5;28;01mif\u001b[39;00m records:\n\u001b[32m    829\u001b[39m         \u001b[38;5;28;01mreturn\u001b[39;00m records\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/consumer/group.py:865\u001b[39m, in \u001b[36mKafkaConsumer._poll_once\u001b[39m\u001b[34m(self, timer, max_records, update_offsets)\u001b[39m\n\u001b[32m    862\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;28mself\u001b[39m.config[\u001b[33m'\u001b[39m\u001b[33mgroup_id\u001b[39m\u001b[33m'\u001b[39m] \u001b[38;5;129;01mis\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m \u001b[38;5;28;01mNone\u001b[39;00m:\n\u001b[32m    863\u001b[39m     poll_timeout_ms = \u001b[38;5;28mmin\u001b[39m(poll_timeout_ms, \u001b[38;5;28mself\u001b[39m._coordinator.time_to_next_poll() * \u001b[32m1000\u001b[39m)\n\u001b[32m--> \u001b[39m\u001b[32m865\u001b[39m records, idle = \u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_fetcher\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mfetch_records\u001b[39;49m\u001b[30;43m(\u001b[39;49m\n\u001b[32m    866\u001b[39m \u001b[30;43m    \u001b[39;49m\u001b[30;43mmax_records\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mupdate_offsets\u001b[39;49m\u001b[30;43m=\u001b[39;49m\u001b[30;43mupdate_offsets\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mtimeout_ms\u001b[39;49m\u001b[30;43m=\u001b[39;49m\u001b[30;43mpoll_timeout_ms\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    867\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m records \u001b[38;5;129;01mand\u001b[39;00m idle \u001b[38;5;129;01mand\u001b[39;00m poll_timeout_ms > \u001b[32m0\u001b[39m:\n\u001b[32m    868\u001b[39m     \u001b[38;5;66;03m# Nothing fetchable and nothing in flight (no assignment, all\u001b[39;00m\n\u001b[32m    869\u001b[39m     \u001b[38;5;66;03m# paused, or no resolvable positions). Sleep up to poll_timeout_ms\u001b[39;00m\n\u001b[32m    870\u001b[39m     \u001b[38;5;66;03m# to avoid busy-looping; poll_timeout_ms is already capped by the\u001b[39;00m\n\u001b[32m    871\u001b[39m     \u001b[38;5;66;03m# coordinator's next-action deadline.\u001b[39;00m\n\u001b[32m    872\u001b[39m     poll_timeout_ms = \u001b[38;5;28mmin\u001b[39m(poll_timeout_ms, \u001b[38;5;28mself\u001b[39m.config[\u001b[33m'\u001b[39m\u001b[33mretry_backoff_ms\u001b[39m\u001b[33m'\u001b[39m])\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/consumer/fetcher.py:252\u001b[39m, in \u001b[36mFetcher.fetch_records\u001b[39m\u001b[34m(self, max_records, update_offsets, timeout_ms)\u001b[39m\n\u001b[32m    249\u001b[39m     fut.add_both(_wake)\n\u001b[32m    251\u001b[39m \u001b[38;5;28;01mtry\u001b[39;00m:\n\u001b[32m--> \u001b[39m\u001b[32m252\u001b[39m     \u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_net\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mrun\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_manager\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mwait_for\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mwakeup\u001b[39;49m\u001b[30;43m,\u001b[39;49m\u001b[30;43m \u001b[39;49m\u001b[30;43mtimeout_ms\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    253\u001b[39m \u001b[38;5;28;01mexcept\u001b[39;00m Errors.KafkaTimeoutError:\n\u001b[32m    254\u001b[39m     \u001b[38;5;28;01mpass\u001b[39;00m\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/site-packages/kafka/net/selector.py:294\u001b[39m, in \u001b[36mNetworkSelector.run\u001b[39m\u001b[34m(self, coro, *args)\u001b[39m\n\u001b[32m    292\u001b[39m     \u001b[38;5;28mself\u001b[39m._pending_waiters[event] = state\n\u001b[32m    293\u001b[39m \u001b[38;5;28mself\u001b[39m.call_soon_threadsafe(waiter)\n\u001b[32m--> \u001b[39m\u001b[32m294\u001b[39m \u001b[30;43mevent\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mwait\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    295\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m state[\u001b[33m'\u001b[39m\u001b[33mexception\u001b[39m\u001b[33m'\u001b[39m] \u001b[38;5;129;01mis\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m \u001b[38;5;28;01mNone\u001b[39;00m:\n\u001b[32m    296\u001b[39m     \u001b[38;5;28;01mraise\u001b[39;00m state[\u001b[33m'\u001b[39m\u001b[33mexception\u001b[39m\u001b[33m'\u001b[39m]  \u001b[38;5;66;03m# pylint: disable=E0702\u001b[39;00m\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/threading.py:655\u001b[39m, in \u001b[36mEvent.wait\u001b[39m\u001b[34m(self, timeout)\u001b[39m\n\u001b[32m    653\u001b[39m signaled = \u001b[38;5;28mself\u001b[39m._flag\n\u001b[32m    654\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m signaled:\n\u001b[32m--> \u001b[39m\u001b[32m655\u001b[39m     signaled = \u001b[30;43mself\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43m_cond\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43mwait\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43mtimeout\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    656\u001b[39m \u001b[38;5;28;01mreturn\u001b[39;00m signaled\n",
      "\u001b[36mFile \u001b[39m\u001b[32m/usr/local/lib/python3.12/threading.py:355\u001b[39m, in \u001b[36mCondition.wait\u001b[39m\u001b[34m(self, timeout)\u001b[39m\n\u001b[32m    353\u001b[39m \u001b[38;5;28;01mtry\u001b[39;00m:    \u001b[38;5;66;03m# restore state no matter what (e.g., KeyboardInterrupt)\u001b[39;00m\n\u001b[32m    354\u001b[39m     \u001b[38;5;28;01mif\u001b[39;00m timeout \u001b[38;5;129;01mis\u001b[39;00m \u001b[38;5;28;01mNone\u001b[39;00m:\n\u001b[32m--> \u001b[39m\u001b[32m355\u001b[39m         \u001b[30;43mwaiter\u001b[39;49m\u001b[30;43m.\u001b[39;49m\u001b[30;43macquire\u001b[39;49m\u001b[30;43m(\u001b[39;49m\u001b[30;43m)\u001b[39;49m\n\u001b[32m    356\u001b[39m         gotit = \u001b[38;5;28;01mTrue\u001b[39;00m\n\u001b[32m    357\u001b[39m     \u001b[38;5;28;01melse\u001b[39;00m:\n",
      "\u001b[31mKeyboardInterrupt\u001b[39m: "
     ]
    }
   ],
   "source": [
    "from kafka import KafkaConsumer\n",
    "import json\n",
    "\n",
    "consumer = KafkaConsumer (\n",
    "    \"demo-topic\",\n",
    "    bootstrap_servers=\"kafka: 9092\",\n",
    "    auto_offset_reset=\"earliest\",\n",
    "    value_deserializer=lambda x: json. loads(x.decode(\"utf-8\"))\n",
    ")\n",
    "\n",
    "for msg in consumer:\n",
    "    print(msg.value)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "afabe918-2e31-45c5-9ce6-6646887863b9",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3 (ipykernel)",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.12.13"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
