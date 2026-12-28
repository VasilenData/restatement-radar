{% docs cik %}SEC company ID (Central Index Key).{% enddocs %}

{% docs company_name_latest %}Company name on its latest filing in the loaded quarters.{% enddocs %}

{% docs tag %}XBRL concept name, for example Revenues or NetIncomeLoss.{% enddocs %}

{% docs period_end %}End date of the period the value covers.{% enddocs %}

{% docs duration_quarters %}Length of that period in quarters. 0 means a point-in-time balance.{% enddocs %}

{% docs fact_key %}MD5 of cik, tag, period_end and duration_quarters. The same key across filings means the same fact.{% enddocs %}

{% docs adsh %}Accession number of the filing that reported this version of the fact.{% enddocs %}

{% docs form %}Report type of that filing: 10-K, 10-Q, or an amendment ending in /A.{% enddocs %}

{% docs is_amendment %}True when that filing is a 10-K/A or 10-Q/A.{% enddocs %}

{% docs filed_date %}Date that filing was made.{% enddocs %}

{% docs accepted_at %}Time the SEC accepted that filing. Breaks ties between filings made on the same day.{% enddocs %}

{% docs source_quarter %}SEC quarterly data set the row was loaded from.{% enddocs %}

{% docs amount %}Reported value in US dollars.{% enddocs %}

{% docs version_no %}1 for the first report of the fact, then 2, 3 and so on, ordered by filed_date, accepted_at and adsh.{% enddocs %}

{% docs previous_amount %}Value in the version before. Null for version 1.{% enddocs %}

{% docs previous_adsh %}Filing of the version before. Null for version 1.{% enddocs %}

{% docs previous_form %}Report type of the version before. Null for version 1.{% enddocs %}

{% docs previous_filed_date %}Filing date of the version before. Null for version 1.{% enddocs %}

{% docs log_ratio %}log10 of the absolute ratio of the new value to the previous one. Values close to 3, 6, -3 or -6 flag a scale error. Null when either value is 0.{% enddocs %}

{% docs label %}Readable name of the concept.{% enddocs %}

{% docs statement %}Financial statement the concept belongs to: income, balance or cash_flow.{% enddocs %}

{% docs via_amendment %}Material changes made in an amendment.{% enddocs %}

{% docs scale_errors %}Changes off by a factor of 1,000 or 1,000,000.{% enddocs %}

{% docs sign_flips %}Changes with the same size and the opposite sign.{% enddocs %}
