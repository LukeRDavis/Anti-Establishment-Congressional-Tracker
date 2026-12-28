"""Generic rules for the AI judges, learned from mistakes they made.

When a review gets something wrong, the fix is a general rule here that every AI judge reads at the
end of its prompt, not a special case in the code. Rules name no person, bill or party: they say how
to read evidence. Add to the right list, keep each rule to one or two sentences, and keep the reason
it was added in the comment beside it.
"""

# read by the member judges (today's members and candidates, and past Congresses)
MEMBER_RULES = [
    # the anchor rule kept being misapplied: supporting areas were used to rule people out
    "The tier turns on aid to Israel. Inconsistency in the other four areas lowers confidence but is not "
    "by itself a reason to rule \"soft\" or \"none\".",
    # tier and bottom line sometimes contradicted each other
    "Your bottom_line must agree with your tier: \"Counts as anti-establishment\" goes with \"hard\" only.",
    # an endorsement a leader gave the person was reported as the person endorsing the leader
    "Leadership support runs one way: report only support THIS PERSON gave a leader. A leader endorsing, "
    "funding or defending this person is not this person's support for the leader.",
    # the routine opening-day Speaker vote was reported as active support
    "Voting for one's own party's Speaker nominee on the floor, or being described as having \"supported\" "
    "them in that vote, is routine and is not leadership support. Only endorsing, nominating, whipping or "
    "campaigning for a leader, or holding an elected leadership post under them, counts.",
    # the user's critical-transparency rule (a permanent mark, enforced by the tracker)
    "A vote AGAINST disclosure listed under critical_transparency_votes is a permanent mark: rule \"none\" and "
    "say so plainly. Describe it only as a vote against disclosure; do not attribute motives.",
    # a leadership finding must be checkable
    "For leadership_support, quote the exact sentence from the dossier that shows it. If no sentence shows "
    "it, give null.",
]

# read by the vote judge (which side of a roll call is anti-interventionist, and in which area)
VOTE_RULES = [
    # financing and trade bans were read as "restricting" and scored backwards
    "A measure that bars a country from trade, financing, loans or support through international "
    "institutions imposes a sanction: imposing it is the interventionist side.",
    # procedural motions were judged by the bill sponsor's vote
    "On a procedural motion (to recommit, table, reconsider, order the previous question), judge which side "
    "delays or blocks the measure itself; the bill's sponsor always opposes motions against their own bill.",
    # critical transparency was claimed for arms-sale reporting, currency "transparency" and an ethics
    # resolution on harassment among adults, none of which meets the test
    "Critical transparency needs at least two of its three factors in the subject of the records "
    "themselves. A bill merely called a transparency act, reporting on arms sales or trade, ethics records "
    "about conduct between adults, or general disclosure rules do not qualify.",
    # a model without web search read two bills named for a well-documented case as "records related to
    # a case" and found none of the factors, though the case's public record shows them plainly
    "Judge the critical-transparency factors from what is publicly established about the case, person or "
    "program the records concern (court records, convictions, official findings, credible reporting), not only "
    "from the bill's own wording: a bill named for a case need not restate what the case was about.",
    # the same disclosure bill was judged critical on its veto override but not on its passage
    "A measure's subject does not change between its roll calls. When other votes on the same measure are "
    "shown as critical transparency, classify this one the same way unless its text adds or removes something "
    "that changes the test (such as a poison pill), and say what.",
    # records about a person convicted of sex offenses against minors were read as having no factor
    "Records about a person convicted of, or credibly accused in court of, sex offenses against minors involve "
    "child_abuse; officially found or credibly reported ties of that person to a foreign or domestic "
    "intelligence service involve foreign_intelligence.",
    # the user's rule: a disclosure vote loaded with a poison pill is no test of principle
    "A disclosure measure that carries a poison pill (an unrelated or objectionable provision a principled "
    "supporter could vote against it for) is not critical transparency: set poison_pill true and "
    "critical_transparency false, and say in the summary what the pill was.",
    # on a motion to refer or table, the disclosure side was not worked out
    "For disclosure_position on a procedural motion, decide which side keeps the disclosure measure "
    "moving toward passage; sending it to committee or tabling it is the side against disclosure.",
    # arms-sale disapproval votes were dismissed as procedural
    "A vote on a resolution disapproving an arms sale, including a motion to discharge or proceed to one, "
    "is relevant: Yea is the anti-interventionist side.",
]


# bump when a rule changes how disclosure measures are read: those votes are judged again
DISCLOSURE_RULES_VERSION = 3


def block(rules):
    return "Rules learned from earlier reviews (apply every one):\n" + "\n".join(f"- {r}" for r in rules)
