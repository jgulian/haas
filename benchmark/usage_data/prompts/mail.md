# Mail and Package Tracking

Check my email daily for USPS Informed Delivery messages. Review the mail shown
and categorize each item as medical, bills, junk, or another appropriate category.

Check for package notifications every hour. Inspect the delivery image to
determine whether the package was delivered to a locker or left by my door.
Let me know when the image shows a package left by the door. If there is no
image, or the image does not establish the location, mark the location as unknown.

If I receive a delivery notification and a separate notification from the locker
manager saying an item was placed in a locker, assume they refer to the same
package. Merge them into one entry and use the locker notification to establish
the locker location, even if the delivery notification has no image.

For packages delivered to lockers, retrieve the pickup QR codes when available
and maintain a simple PDF or HTML page that I can open. For each package, show:

- The locker name or location.
- The pickup QR code, or a note that no code was found.
- When the delivery notification was received.
- How long the package has been in the locker, using the delivery time when
  available and otherwise labeling the notification time as an estimate.

When I tell you I have collected the packages, assume the lockers are empty and
clear the outstanding-package list. Until then, carry forward packages found on
previous days since my last collection message, adding new deliveries without
duplicating existing entries.
