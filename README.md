

# Step 1
## Open a new terminal.
## Drag the project into it by: typing cd and a space. Then drag the project path to the terminal and click Enter

## Create a virtual environment using this command:
python3 -m venv autoscale_env
## Let’s activate the virtual environment using the command:
### If you are using Command Prompt: 
autoscale_env\Scripts\activate
### If you are using PowerShell: 
.\autoscale_env\Scripts\Activate

## The terminal should now begin with the virtual environment’s name. For example,
 (autoscale_env) C:\path\to\project>

## Finally, let’s install our requirements for the project:
 pip3 install -r requirements.txt

## Now, we can start our app with the command:
 python3 app.py


## Open a new terminal and drag the project into it by:
## typing cd and a space. Then drag the project path to the terminal and click Enter

## Then activate the virtual environment using the commands above

## Lastly run:
python3 compare.py
