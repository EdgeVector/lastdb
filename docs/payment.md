# Resume LastDB Cloud after a failed payment

Local changes stay queued on this device. Uploads and downloads are paused. After **30 days of continuous nonpayment**, cloud copies may be permanently deleted. Turning sync off does not extend this deadline.

## Update your payment method

On the affected device, run this in a terminal as the owner. If you use multiple homes, insert `--data-dir PATH` immediately after `lastdb` in every command below. Check the home with `lastdb status` first.

```sh
lastdb cloud payment portal
```

Open the private link printed in your terminal within five minutes. LastDB exchanges it once and redirects you to Stripe. Older releases print the Stripe link directly. Update the payment method and pay any outstanding invoice. Keep the link private. Never paste a payment link, key or recovery phrase into chat.

If your subscription already ended, start a new one with `lastdb cloud payment checkout`.

## Verify that sync resumes

```sh
lastdb cloud payment status
lastdb status
```

Once billing is active, LastDB retries automatically while sync is on. Check that pending uploads finish. If you previously turned sync off, run `lastdb cloud sync on` on this device.

## Keep working locally

```sh
lastdb cloud sync off
```

This stops sync and reminders for this home. It leaves billing and any cloud deletion deadline in place. To manage or cancel billing too, run `lastdb cloud sync off --manage-subscription` and complete cancellation in the portal.

## Free months

While your home is in a free period, `lastdb status` shows when it ends:

```text
Free months end: 2027-04-19. To keep syncing after that, keep a card on file: 'lastdb cloud payment portal'.
```

`lastdb cloud payment status` shows the same date. In the last 14 days, interactive commands also print a one-line reminder:

```text
Reminder: free LastDB Cloud months end on 2027-04-19. To keep syncing after that, keep a card on file: 'lastdb cloud payment portal'.
```

With sync on, LastDB asks for the payment status shortly after it starts and then about once a day. The dates use UTC. LastDB Cloud does not tell the node whether a card is on file, so the line and the reminder appear either way. With a card on file, billing starts on that date and sync continues.

## After the free months end

If the free months end with no card, uploads and downloads pause and local changes stay queued. `lastdb status` shows `Cloud sync: STOPPED — free months ended`, and LastDB shows the date from which the cloud copies may be permanently deleted. This is not a failed payment. To restore sync, subscribe before that date:

```sh
lastdb cloud payment checkout
lastdb cloud payment status
```

Turning sync off stops the reminders for this home. The deletion date still applies, and your local data stays on this device.
