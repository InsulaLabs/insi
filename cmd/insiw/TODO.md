insiw is supposed to be a self-contained svelte 5 application whose env takes where the insid bin and insic bin is. 

then, the user (no login) can upload / select a cluster yaml. 

from there we need a nice ui/ux to start/stop nodes. run-as node, etc. its basically a UI for the insid and insic. 

the website is meant to be a local developer panel that uses their current builds of insid and insic, so we can't use them "as a library" its meant to dev and exercise the insid and insic, running them on the local machine.

A left-thand-side minimal corperate monochrome dashboard should do it. we want this to have reusable components, show logs, show process output pid, how much memory its consuming, and pull in a free chart library so we can monitor its reseource usage. 

user may CRUD api keys as insi admin, in which case, take the information they supply for the following and write a "keys.json" file add this to .gitignore

this keys.json is the backing of the panel for crud keys and the name in which they exist within the system

it should load them, and be able to launch insic with them at the user-selected instance (from ui) and we should have a nice graphic showing the nodes, being able to click to send command. 

really mull this over and make it a nice experience. focus on properly invoking and manging the processes (see where we do that with procman in insi itself, its an established pattern)

