"""Small outcome checks shared by matching, price collection and display."""


def compatible_outcomes(pair):
    """A named outcome cannot be the same choice as an exchange's 'Other' bucket."""
    generic = {"other", "others", "anyother", "noneoftheabove"}

    def label(exchange):
        values = (
            pair.get(f"{exchange}_outcome_label"),
            pair.get(f"{exchange}_yes_label"),
        )
        value = next((v for v in values if isinstance(v, str) and v.strip()), "")
        return "".join(
            character for character in value.casefold() if character.isalnum()
        )

    kalshi, polymarket = label("kalshi"), label("polymarket")
    return not (
        kalshi and polymarket and ((kalshi in generic) != (polymarket in generic))
    )
