# Demo run

![Full run](simulate.png)

![Demo API](demo-api.png)

Recording: [demo.gif](demo.gif) or [demo.mp4](demo.mp4).

Output of `make simulate`: the real `NudgeWorkflow` running in Temporal's in-memory test environment with a fast-forwarded clock. WhatsApp fails twice and succeeds on the third try, SMS rejects the number so it is not retried, and the user completes the stage before the last nudge.

```text
Scenario: checkout/payment_pending for u_42, time zone Asia/Kolkata, quiet hours 21:00-09:00
Planned (if the user never completes):
  #1 whatsapp Mon 20:45
  #2 sms      Tue 09:00  (due 00:45, moved out of quiet hours)
  #3 email    Tue 13:00
  #4 voice    Tue 17:00

Mon 20:15  stage_entered -> start workflow nudge/checkout/payment_pending/u_42
Mon 20:45  nudge #1 via whatsapp sent (provider calls: 3)
Tue 09:00  nudge #2 via sms      failed, not retried further (provider calls: 1)
Tue 13:00  nudge #3 via email    sent (provider calls: 1)
Tue 13:15  user completes the stage -> signal stage-completed, remaining nudges cancelled

Result: completed after 2 sent of 3 scheduled
```
