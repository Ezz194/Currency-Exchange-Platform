import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
import os
load_dotenv()
# Create the connection string
connection_string = os.getenv("DATABASE_URL")

# Create the engine
engine = create_engine(connection_string)
with engine.connect() as connection:
    result = connection.execute(text("SELECT * from exchange_rates_current"))
    df = pd.DataFrame(result.fetchall())
    df.columns= result.keys()
    df.loc[len(df)] = ["USDUSD", 1, 'USD', 'USD', df['timestamp'].iloc[0]]
def main():
    st.title('Currency Exchange Rates')
    st.text('')
    
    col1, col2, col3 = st.columns(3)

    with col1: 
        st.header('Source')
        source = st.selectbox(
            label='Select Source Currency', 
            options=df['target'], 
            index=len(df)-1, # Default to USD (the last one you added)
            key='source_select' # Added a key
        )
        
        st.header('Target')
        target = st.selectbox(
            label='Select Target Currency', 
            options=df['target'], 
            key='target_select',
            index=0 # Default to the first currency in the list
        )
        
    # --- New Conversion Logic ---
    try:
        # Get the rate for the source currency (e.g., 1 USD = 0.92 EUR)
        rate_source_usd = df[df['target'] == source]['rate'].iloc[0]
        
        # Get the rate for the target currency (e.g., 1 USD = 150 JPY)
        rate_target_usd = df[df['target'] == target]['rate'].iloc[0]

        # Calculate the cross-rate (Source -> Target)
        # Example: (1 USD = 150 JPY) / (1 USD = 0.92 EUR) = 163 JPY / 1 EUR
        conversion_rate = rate_target_usd / rate_source_usd
        
        # Calculate the inverse rate (Target -> Source) for two-way binding
        inverse_rate = rate_source_usd / rate_target_usd
        
    except (IndexError, ZeroDivisionError):
        st.error("Could not calculate exchange rate. Check data.")
        conversion_rate = 0.0
        inverse_rate = 0.0
    
    # --- Callbacks for two-way binding ---
    def source_amount_changed():
        """When the 'Amount' box is changed, update the 'Converted Amount'."""
        if conversion_rate != 0:
            st.session_state.target_amount = st.session_state.source_amount * conversion_rate

    def target_amount_changed():
        """When the 'Converted Amount' box is changed, update the 'Amount'."""
        if inverse_rate != 0:
            st.session_state.source_amount = st.session_state.target_amount * inverse_rate

    # --- Check if currencies changed to reset amounts ---
    # This ensures the numbers update when you pick new currencies
    if 'prev_source' not in st.session_state: st.session_state.prev_source = source
    if 'prev_target' not in st.session_state: st.session_state.prev_target = target
    
    # Initialize amounts in session state if they don't exist
    if 'source_amount' not in st.session_state:
        st.session_state.source_amount = 1.0
    if 'target_amount' not in st.session_state:
        st.session_state.target_amount = 1.0 * conversion_rate

    # If currency selection changed, reset source amount to 1 and recalculate target
    if (st.session_state.prev_source != source) or (st.session_state.prev_target != target):
        st.session_state.source_amount = 1.0
        st.session_state.target_amount = 1.0 * conversion_rate
        # Store the new selections as the "previous" ones
        st.session_state.prev_source = source
        st.session_state.prev_target = target

    with col2:
        st.header('')
        # Display "1" for the source unit
        st.text_input('Rate', value='1', disabled=True, key='rate_1_display')
        st.header('')
        
        # Display the calculated conversion rate
        st.text_input(
            'Rate', 
            value=f"{conversion_rate:.4f}", # Format to 4 decimal places
            disabled=True,
            key='rate_2_display'
        )
    
    with col3:
        st.header('')
        # Source amount input
        st.number_input(
            "Amount",
            min_value=0.0,
            step=1.0,
            key='source_amount', # This key links to st.session_state.source_amount
            on_change=source_amount_changed,
            placeholder="Enter a number"
        )

        st.header('')

        # Target amount input
        st.number_input(
            "Converted Amount",
            min_value=0.0,
            step=1.0,
            key='target_amount', # This key links to st.session_state.target_amount
            on_change=target_amount_changed,
            placeholder="Enter a number"
        )
if __name__ == '__main__':
        main()
