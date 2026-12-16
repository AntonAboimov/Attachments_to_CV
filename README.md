# Attachments for CV

This section presents examples of SQL queries.

### _File: 1. Reg_bots_

Identifies sequences of 10 or more users who registered consecutively (with no more than 3 minutes between registrations and user IDs increasing by 1 or 2) and share the same country and language.

The output includes the registration date of the first user in the sequence and the length of the sequence.

### _File: 2.1. Create_Tables_

Creates tables required for the query in section 2.2 (optional).

### _File: 2.2. Same_attribute_

Identifies cases where 5 or more different users share the same attribute (credit card number / address / IP address).

The output includes:
- Attribute;
- Number of users in the group sharing the attribute;
- Sequence of users identified in the group;
- Date when the attribute was first used by a user in the database;
- Date of the latest update related to this match.

Only sequences where the latest update (i.e. the addition of the last user) falls on the reporting date are included in the report.

### _File: 3. Payment_retry_

Calculates the number of retry payments made by users after their previous payment failed.

Users are divided into three groups: "unable to complete payments", "both failed and successful payments", and "no payment issues".

### _File: 4. Free_seats_&_Cumulative_pass-er_

Shows the number of available seats for each flight and their percentage of the aircraft's total seating capacity.

Also calculates the cumulative number of passengers departing from each airport on each day.

### _File: 5. Flight_destination_

Calculates the distance between airports connected by direct flights and compares it with the maximum permitted flight range of the aircraft operating those routes.

### _File: 6. TOP-1_rent_

Provides the following metrics for each store:
- The day with the highest number of rented films;
- The number of films rented on that day;
- The day with the lowest total film sales revenue;
- The total sales revenue on that day.
